//! Visões somente-leitura de estado e o registro de visões nomeadas.

use super::error::{QueryError, Result};
use std::collections::BTreeMap;
use std::fmt;
use std::ops::Bound;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Número máximo padrão de entradas de uma [`MemoryView`].
pub const DEFAULT_MAX_ENTRIES: usize = 1_000_000;

/// Número máximo padrão de visões em um [`StateRegistry`].
pub const DEFAULT_MAX_VIEWS: usize = 256;

/// Tamanho máximo, em caracteres, do nome de uma visão.
pub const MAX_VIEW_NAME_LEN: usize = 64;

/// Estatísticas de uma visão.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StateStats {
    /// Quantidade de entradas.
    pub entries: u64,
    /// Soma dos tamanhos (em bytes) de chaves e valores.
    pub bytes: u64,
    /// Versão do snapshot que originou a visão.
    pub version: u64,
}

/// Visão somente-leitura de um estado chave/valor.
pub trait QueryableState: Send + Sync {
    /// Valor associado à chave, se existir.
    fn get(&self, key: &str) -> Option<String>;

    /// Até `limit` entradas cuja chave começa com `prefix`, em ordem crescente de chave.
    fn scan(&self, prefix: &str, limit: usize) -> Vec<(String, String)>;

    /// Estatísticas atuais da visão.
    fn stats(&self) -> StateStats;
}

/// Visão em memória, imutável, construída a partir de um snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MemoryView {
    entries: BTreeMap<String, String>,
    version: u64,
    bytes: u64,
}

impl MemoryView {
    /// Constrói a visão com o limite padrão de [`DEFAULT_MAX_ENTRIES`] entradas.
    pub fn from_snapshot<I>(version: u64, snapshot: I) -> Result<Self>
    where
        I: IntoIterator<Item = (String, String)>,
    {
        Self::from_snapshot_capped(version, snapshot, DEFAULT_MAX_ENTRIES)
    }

    /// Constrói a visão limitando o número de entradas distintas a `max_entries`.
    ///
    /// Chaves repetidas: a última ocorrência vence. Excedido o limite, devolve
    /// [`QueryError::Capacity`] sem continuar consumindo o iterador.
    pub fn from_snapshot_capped<I>(version: u64, snapshot: I, max_entries: usize) -> Result<Self>
    where
        I: IntoIterator<Item = (String, String)>,
    {
        let mut entries = BTreeMap::new();
        for (k, v) in snapshot {
            entries.insert(k, v);
            if entries.len() > max_entries {
                return Err(QueryError::Capacity(format!(
                    "snapshot excede {max_entries} entradas"
                )));
            }
        }
        let bytes = entries.iter().fold(0u64, |acc, (k, v)| {
            acc.saturating_add((k.len() as u64).saturating_add(v.len() as u64))
        });
        Ok(Self {
            entries,
            version,
            bytes,
        })
    }

    /// Número de entradas.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Indica se a visão está vazia.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Versão do snapshot.
    pub fn version(&self) -> u64 {
        self.version
    }
}

impl QueryableState for MemoryView {
    fn get(&self, key: &str) -> Option<String> {
        self.entries.get(key).cloned()
    }

    fn scan(&self, prefix: &str, limit: usize) -> Vec<(String, String)> {
        self.entries
            .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(|(k, _)| k.starts_with(prefix))
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    fn stats(&self) -> StateStats {
        StateStats {
            entries: self.entries.len() as u64,
            bytes: self.bytes,
            version: self.version,
        }
    }
}

type ViewMap = BTreeMap<String, Arc<dyn QueryableState>>;

/// Registro compartilhado de visões nomeadas. Clonar compartilha o mesmo registro.
#[derive(Clone)]
pub struct StateRegistry {
    inner: Arc<RwLock<ViewMap>>,
    max_views: usize,
}

impl Default for StateRegistry {
    fn default() -> Self {
        Self::with_max_views(DEFAULT_MAX_VIEWS)
    }
}

impl fmt::Debug for StateRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateRegistry")
            .field("views", &self.names())
            .field("max_views", &self.max_views)
            .finish()
    }
}

fn validate_name(name: &str) -> Result<()> {
    let ok = !name.is_empty()
        && name.chars().count() <= MAX_VIEW_NAME_LEN
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
    if ok {
        Ok(())
    } else {
        Err(QueryError::InvalidInput(format!(
            "nome de visão inválido: {name:?}"
        )))
    }
}

impl StateRegistry {
    /// Cria um registro vazio com limite de `max_views` visões.
    pub fn with_max_views(max_views: usize) -> Self {
        Self {
            inner: Arc::new(RwLock::new(BTreeMap::new())),
            max_views,
        }
    }

    fn read(&self) -> RwLockReadGuard<'_, ViewMap> {
        self.inner.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, ViewMap> {
        self.inner.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Registra uma visão nova; falha se o nome já existir ou o limite for atingido.
    pub fn register(&self, name: &str, view: Arc<dyn QueryableState>) -> Result<()> {
        validate_name(name)?;
        let mut map = self.write();
        if map.contains_key(name) {
            return Err(QueryError::Duplicate(name.to_owned()));
        }
        if map.len() >= self.max_views {
            return Err(QueryError::Capacity(format!(
                "máximo de {} visões",
                self.max_views
            )));
        }
        map.insert(name.to_owned(), view);
        Ok(())
    }

    /// Insere ou substitui atomicamente uma visão (ex.: novo snapshot).
    /// Devolve a visão anterior, se havia.
    pub fn publish(
        &self,
        name: &str,
        view: Arc<dyn QueryableState>,
    ) -> Result<Option<Arc<dyn QueryableState>>> {
        validate_name(name)?;
        let mut map = self.write();
        if !map.contains_key(name) && map.len() >= self.max_views {
            return Err(QueryError::Capacity(format!(
                "máximo de {} visões",
                self.max_views
            )));
        }
        Ok(map.insert(name.to_owned(), view))
    }

    /// Remove uma visão, devolvendo-a.
    pub fn remove(&self, name: &str) -> Option<Arc<dyn QueryableState>> {
        self.write().remove(name)
    }

    /// Obtém uma visão pelo nome.
    pub fn get(&self, name: &str) -> Option<Arc<dyn QueryableState>> {
        self.read().get(name).cloned()
    }

    /// Nomes das visões, em ordem alfabética.
    pub fn names(&self) -> Vec<String> {
        self.read().keys().cloned().collect()
    }

    /// Número de visões registradas.
    pub fn len(&self) -> usize {
        self.read().len()
    }

    /// Indica se não há visões.
    pub fn is_empty(&self) -> bool {
        self.read().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(pairs: &[(&str, &str)], version: u64) -> MemoryView {
        MemoryView::from_snapshot(
            version,
            pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())),
        )
        .unwrap()
    }

    #[test]
    fn get_e_stats() {
        let v = view(&[("a", "1"), ("bb", "22")], 7);
        assert_eq!(v.get("a").as_deref(), Some("1"));
        assert_eq!(v.get("zz"), None);
        let s = v.stats();
        assert_eq!(s.entries, 2);
        assert_eq!(s.bytes, 1 + 1 + 2 + 2);
        assert_eq!(s.version, 7);
        assert_eq!(v.len(), 2);
        assert!(!v.is_empty());
        assert_eq!(v.version(), 7);
    }

    #[test]
    fn scan_por_prefixo_ordenado_e_limitado() {
        let v = view(
            &[
                ("a1", "x"),
                ("a2", "y"),
                ("a3", "z"),
                ("b1", "w"),
                ("", "e"),
            ],
            1,
        );
        let r = v.scan("a", 10);
        assert_eq!(
            r.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            ["a1", "a2", "a3"]
        );
        assert_eq!(v.scan("a", 2).len(), 2);
        assert_eq!(v.scan("a", 0).len(), 0);
        assert_eq!(v.scan("c", 5).len(), 0);
        assert_eq!(v.scan("", 100).len(), 5);
        assert_eq!(v.scan("b1", 5), vec![("b1".to_string(), "w".to_string())]);
    }

    #[test]
    fn ultima_ocorrencia_vence() {
        let v = view(&[("k", "velho"), ("k", "novo")], 1);
        assert_eq!(v.get("k").as_deref(), Some("novo"));
        assert_eq!(v.stats().entries, 1);
        assert_eq!(v.stats().bytes, 1 + 4);
    }

    #[test]
    fn limite_de_entradas() {
        let dados = (0..5).map(|i| (format!("k{i}"), "v".to_string()));
        assert!(matches!(
            MemoryView::from_snapshot_capped(1, dados, 4),
            Err(QueryError::Capacity(_))
        ));
        let dados = (0..4).map(|i| (format!("k{i}"), "v".to_string()));
        assert_eq!(
            MemoryView::from_snapshot_capped(1, dados, 4).unwrap().len(),
            4
        );
    }

    #[test]
    fn visao_vazia_por_default() {
        let v = MemoryView::default();
        assert!(v.is_empty());
        assert_eq!(v.stats(), StateStats::default());
        assert!(v.scan("", 10).is_empty());
    }

    #[test]
    fn registro_basico() {
        let r = StateRegistry::default();
        assert!(r.is_empty());
        r.register("b", Arc::new(view(&[("x", "1")], 1))).unwrap();
        r.register("a", Arc::new(MemoryView::default())).unwrap();
        assert_eq!(r.names(), ["a", "b"]);
        assert_eq!(r.len(), 2);
        assert_eq!(r.get("b").unwrap().get("x").as_deref(), Some("1"));
        assert!(r.get("c").is_none());
        assert!(r.remove("a").is_some());
        assert!(r.remove("a").is_none());
        assert_eq!(r.len(), 1);
    }

    #[test]
    fn registro_rejeita_duplicata_nome_invalido_e_excesso() {
        let r = StateRegistry::with_max_views(2);
        r.register("a", Arc::new(MemoryView::default())).unwrap();
        assert!(matches!(
            r.register("a", Arc::new(MemoryView::default())),
            Err(QueryError::Duplicate(_))
        ));
        for ruim in ["", "com espaço", "a/b", &"x".repeat(MAX_VIEW_NAME_LEN + 1)] {
            assert!(matches!(
                r.register(ruim, Arc::new(MemoryView::default())),
                Err(QueryError::InvalidInput(_))
            ));
        }
        r.register("b", Arc::new(MemoryView::default())).unwrap();
        assert!(matches!(
            r.register("c", Arc::new(MemoryView::default())),
            Err(QueryError::Capacity(_))
        ));
        assert!(matches!(
            r.publish("c", Arc::new(MemoryView::default())),
            Err(QueryError::Capacity(_))
        ));
    }

    #[test]
    fn publish_substitui_atomicamente() {
        let r = StateRegistry::with_max_views(1);
        assert!(r
            .publish("v", Arc::new(view(&[("k", "1")], 1)))
            .unwrap()
            .is_none());
        let antigo = r
            .publish("v", Arc::new(view(&[("k", "2")], 2)))
            .unwrap()
            .unwrap();
        assert_eq!(antigo.get("k").as_deref(), Some("1"));
        assert_eq!(r.get("v").unwrap().get("k").as_deref(), Some("2"));
    }

    #[test]
    fn clone_compartilha_registro_e_debug_lista_nomes() {
        let r = StateRegistry::default();
        let r2 = r.clone();
        r.register("a", Arc::new(MemoryView::default())).unwrap();
        assert_eq!(r2.names(), ["a"]);
        assert!(format!("{r:?}").contains("\"a\""));
    }

    #[test]
    fn registro_e_send_sync() {
        fn assert_ss<T: Send + Sync>() {}
        assert_ss::<StateRegistry>();
        assert_ss::<MemoryView>();
    }
}
