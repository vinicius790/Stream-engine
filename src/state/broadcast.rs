//! Estado de Broadcast com versionamento e fluxo conectado (Broadcast State Pattern).
//!
//! Permite que um fluxo de controle/regras atualize o estado (`BroadcastState`)
//! com controle estrito de versões incrementais a cada mutação (`put`, `remove`).
//! O fluxo keyed conectado (`BroadcastConnect` / `Connected`) consome o estado
//! em modo estritamente somente leitura (`ReadOnlyBroadcast`).

use std::collections::HashMap;
use std::hash::Hash;
use std::ops::Deref;

/// Estado compartilhado em broadcast com controle incremental de versão.
#[derive(Debug, Clone)]
pub struct BroadcastState<K, V> {
    data: HashMap<K, V>,
    version: u64,
}

// Manuais: a igualdade de `HashMap` exige `K: Eq + Hash`, que o derive não impõe.
impl<K: Eq + Hash, V: PartialEq> PartialEq for BroadcastState<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version && self.data == other.data
    }
}

impl<K: Eq + Hash, V: Eq> Eq for BroadcastState<K, V> {}

impl<K, V> Default for BroadcastState<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> BroadcastState<K, V> {
    /// Cria um novo `BroadcastState` vazio na versão 0.
    pub fn new() -> Self {
        Self {
            data: HashMap::new(),
            version: 0,
        }
    }

    /// Retorna a versão atual do estado de broadcast.
    #[inline]
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Retorna a quantidade de entradas armazenadas.
    #[inline]
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Retorna `true` se o estado estiver vazio.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Retorna uma referência ao mapa interno de dados/entradas.
    #[inline]
    pub fn entries(&self) -> &HashMap<K, V> {
        &self.data
    }

    /// Iterador sobre as entradas `(&K, &V)`.
    #[inline]
    pub fn iter(&self) -> std::collections::hash_map::Iter<'_, K, V> {
        self.data.iter()
    }

    /// Obtém uma visualização somente leitura do estado de broadcast.
    #[inline]
    pub fn read_only(&self) -> ReadOnlyBroadcast<'_, K, V> {
        ReadOnlyBroadcast::new(self)
    }

    /// Alias para `read_only`.
    #[inline]
    pub fn as_read_only(&self) -> ReadOnlyBroadcast<'_, K, V> {
        ReadOnlyBroadcast::new(self)
    }
}

impl<K, V> BroadcastState<K, V>
where
    K: Eq + Hash,
{
    /// Insere ou atualiza uma entrada de regra/dado, incrementando a versão.
    pub fn put(&mut self, key: K, value: V) -> Option<V> {
        self.version = self.version.saturating_add(1);
        self.data.insert(key, value)
    }

    /// Alias didático para `put`.
    #[inline]
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.put(key, value)
    }

    /// Remove uma entrada pelo identificador, incrementando a versão se ela
    /// existia (remover chave ausente não altera o estado nem a versão).
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let removed = self.data.remove(key);
        if removed.is_some() {
            self.version = self.version.saturating_add(1);
        }
        removed
    }

    /// Consulta um valor por chave.
    #[inline]
    pub fn get(&self, key: &K) -> Option<&V> {
        self.data.get(key)
    }

    /// Verifica se uma chave está presente no estado.
    #[inline]
    pub fn contains_key(&self, key: &K) -> bool {
        self.data.contains_key(key)
    }

    /// Limpa todas as entradas e incrementa a versão se o estado não estava vazio.
    pub fn clear(&mut self) {
        if !self.data.is_empty() {
            self.data.clear();
            self.version = self.version.saturating_add(1);
        }
    }
}

/// Handle somente leitura para o `BroadcastState`.
#[derive(Debug)]
pub struct ReadOnlyBroadcast<'a, K, V> {
    state: &'a BroadcastState<K, V>,
}

// Manuais: `#[derive(Clone, Copy)]` exigiria `K: Copy, V: Copy`, mas o handle
// é só uma referência compartilhada.
impl<K, V> Clone for ReadOnlyBroadcast<'_, K, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K, V> Copy for ReadOnlyBroadcast<'_, K, V> {}

impl<'a, K, V> ReadOnlyBroadcast<'a, K, V> {
    /// Cria uma nova visualização somente leitura em torno de um `BroadcastState`.
    pub fn new(state: &'a BroadcastState<K, V>) -> Self {
        Self { state }
    }

    /// Retorna a versão do estado inspecionado.
    #[inline]
    pub fn version(&self) -> u64 {
        self.state.version()
    }

    /// Retorna a quantidade de entradas.
    #[inline]
    pub fn len(&self) -> usize {
        self.state.len()
    }

    /// Retorna `true` se o estado estiver vazio.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    /// Retorna uma referência ao mapa interno de entradas.
    #[inline]
    pub fn entries(&self) -> &HashMap<K, V> {
        self.state.entries()
    }

    /// Iterador sobre as entradas `(&K, &V)`.
    #[inline]
    pub fn iter(&self) -> std::collections::hash_map::Iter<'_, K, V> {
        self.state.iter()
    }
}

impl<'a, K, V> ReadOnlyBroadcast<'a, K, V>
where
    K: Eq + Hash,
{
    /// Consulta um valor por chave em modo somente leitura.
    #[inline]
    pub fn get(&self, key: &K) -> Option<&V> {
        self.state.get(key)
    }

    /// Verifica se uma chave existe em modo somente leitura.
    #[inline]
    pub fn contains_key(&self, key: &K) -> bool {
        self.state.contains_key(key)
    }
}

impl<'a, K, V> Deref for ReadOnlyBroadcast<'a, K, V> {
    type Target = BroadcastState<K, V>;

    fn deref(&self) -> &Self::Target {
        self.state
    }
}

/// Elemento de fluxo conectado entre lado keyed e lado de broadcast/controle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Connected<Keyed, Broadcast> {
    /// Elemento do fluxo regular/keyed.
    Keyed(Keyed),
    /// Elemento do fluxo de controle/broadcast.
    Broadcast(Broadcast),
}

impl<Keyed, Broadcast> Connected<Keyed, Broadcast> {
    /// Cria uma variante `Keyed`.
    pub fn keyed(k: Keyed) -> Self {
        Self::Keyed(k)
    }

    /// Cria uma variante `Broadcast`.
    pub fn broadcast(b: Broadcast) -> Self {
        Self::Broadcast(b)
    }

    /// Retorna `true` se for um elemento `Keyed`.
    pub fn is_keyed(&self) -> bool {
        matches!(self, Self::Keyed(_))
    }

    /// Retorna `true` se for um elemento `Broadcast`.
    pub fn is_broadcast(&self) -> bool {
        matches!(self, Self::Broadcast(_))
    }

    /// Referência ao elemento keyed, se for essa variante.
    pub fn as_keyed(&self) -> Option<&Keyed> {
        match self {
            Self::Keyed(k) => Some(k),
            Self::Broadcast(_) => None,
        }
    }

    /// Referência ao elemento de broadcast, se for essa variante.
    pub fn as_broadcast(&self) -> Option<&Broadcast> {
        match self {
            Self::Broadcast(b) => Some(b),
            Self::Keyed(_) => None,
        }
    }
}

/// Operador / conector de fluxo que mantém um `BroadcastState` e processa
/// elementos conectados com isolamento de leitura para o lado keyed.
#[derive(Debug, Clone)]
pub struct BroadcastConnect<BK, BV> {
    pub state: BroadcastState<BK, BV>,
}

impl<BK, BV> Default for BroadcastConnect<BK, BV> {
    fn default() -> Self {
        Self::new()
    }
}

impl<BK, BV> BroadcastConnect<BK, BV> {
    /// Cria um novo `BroadcastConnect` com estado vazio.
    pub fn new() -> Self {
        Self {
            state: BroadcastState::new(),
        }
    }

    /// Cria a partir de um `BroadcastState` já existente.
    pub fn from_state(state: BroadcastState<BK, BV>) -> Self {
        Self { state }
    }

    /// Referência ao estado de broadcast.
    pub fn state(&self) -> &BroadcastState<BK, BV> {
        &self.state
    }

    /// Referência mutável ao estado de broadcast.
    pub fn state_mut(&mut self) -> &mut BroadcastState<BK, BV> {
        &mut self.state
    }

    /// Visualização somente leitura do estado de broadcast atual.
    pub fn read_only(&self) -> ReadOnlyBroadcast<'_, BK, BV> {
        self.state.read_only()
    }
}

impl<BK, BV> BroadcastConnect<BK, BV>
where
    BK: Eq + Hash + Clone,
    BV: Clone,
{
    /// Atualiza ou insere uma regra de broadcast.
    pub fn update_rule(&mut self, key: BK, value: BV) -> Option<BV> {
        self.state.put(key, value)
    }

    /// Remove uma regra de broadcast.
    pub fn remove_rule(&mut self, key: &BK) -> Option<BV> {
        self.state.remove(key)
    }

    /// Processa um registro keyed aplicando uma função com visão somente leitura das regras.
    pub fn process_keyed<T, Out, F>(&self, item: T, mut f: F) -> Out
    where
        F: FnMut(T, ReadOnlyBroadcast<'_, BK, BV>) -> Out,
    {
        f(item, self.state.read_only())
    }

    /// Processa um único elemento conectado (`Connected::Broadcast` muta regras;
    /// `Connected::Keyed` invoca o callback com `ReadOnlyBroadcast`).
    pub fn process_element<T, Out, F>(
        &mut self,
        element: Connected<T, (BK, Option<BV>)>,
        mut on_keyed: F,
    ) -> Option<Out>
    where
        F: FnMut(T, ReadOnlyBroadcast<'_, BK, BV>) -> Out,
    {
        match element {
            Connected::Broadcast((key, Some(val))) => {
                self.update_rule(key, val);
                None
            }
            Connected::Broadcast((key, None)) => {
                self.remove_rule(&key);
                None
            }
            Connected::Keyed(item) => {
                let ro = self.state.read_only();
                Some(on_keyed(item, ro))
            }
        }
    }

    /// Processa uma sequência de elementos conectados na ordem dada e devolve
    /// as saídas do lado keyed (cada uma vê as regras vigentes naquele ponto).
    pub fn process_all<T, Out, F>(
        &mut self,
        elements: impl IntoIterator<Item = Connected<T, (BK, Option<BV>)>>,
        mut on_keyed: F,
    ) -> Vec<Out>
    where
        F: FnMut(T, ReadOnlyBroadcast<'_, BK, BV>) -> Out,
    {
        elements
            .into_iter()
            .filter_map(|el| self.process_element(el, &mut on_keyed))
            .collect()
    }

    /// Conecta duas sequências em elementos `Connected`, com o lado de
    /// **broadcast primeiro**: as regras iniciais ficam disponíveis antes do
    /// primeiro elemento keyed (padrão "carregar configuração e depois dados").
    pub fn connect_iter<T, B>(
        keyed: impl IntoIterator<Item = T>,
        broadcast: impl IntoIterator<Item = B>,
    ) -> Vec<Connected<T, B>> {
        let mut out: Vec<Connected<T, B>> =
            broadcast.into_iter().map(Connected::Broadcast).collect();
        out.extend(keyed.into_iter().map(Connected::Keyed));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn put_remove_version() {
        let mut bs = BroadcastState::new();
        assert_eq!(bs.version(), 0);
        assert_eq!(bs.len(), 0);
        assert!(bs.is_empty());

        let prev = bs.put("max_discount", 15);
        assert_eq!(prev, None);
        assert_eq!(bs.version(), 1);
        assert_eq!(bs.get(&"max_discount"), Some(&15));

        // Atualização sobrescrevendo valor
        let prev2 = bs.put("max_discount", 20);
        assert_eq!(prev2, Some(15));
        assert_eq!(bs.version(), 2);
        assert_eq!(bs.get(&"max_discount"), Some(&20));

        // Inserção de segunda chave
        bs.put("alert_enabled", 1);
        assert_eq!(bs.version(), 3);
        assert_eq!(bs.len(), 2);

        // Remoção de chave existente incrementa versão
        let removed = bs.remove(&"max_discount");
        assert_eq!(removed, Some(20));
        assert_eq!(bs.version(), 4);
        assert_eq!(bs.get(&"max_discount"), None);
        assert_eq!(bs.len(), 1);
    }

    #[test]
    fn remove_missing_key_keeps_version() {
        let mut bs: BroadcastState<String, i32> = BroadcastState::new();
        bs.put("a".to_string(), 1);
        assert_eq!(bs.remove(&"zz".to_string()), None);
        assert_eq!(bs.version(), 1);
        bs.clear();
        assert_eq!(bs.version(), 2);
        // Handle read-only é Copy mesmo com K/V não-Copy.
        let ro = bs.read_only();
        let ro2 = ro;
        assert!(ro.is_empty() && ro2.is_empty());
    }

    #[test]
    fn connect_iter_puts_rules_first() {
        let elements =
            BroadcastConnect::<&str, i32>::connect_iter(vec![5, 15], vec![("limit", Some(10))]);
        assert!(elements[0].is_broadcast());
        let mut connector = BroadcastConnect::new();
        let out = connector.process_all(elements, |v, ro| v > *ro.get(&"limit").unwrap_or(&0));
        assert_eq!(out, vec![false, true]);
    }

    #[test]
    fn read_only_broadcast_isolation() {
        let mut bs = BroadcastState::new();
        bs.put("currency", "BRL");
        bs.put("tax_rate", "0.10");

        let ro = bs.read_only();
        assert_eq!(ro.version(), 2);
        assert_eq!(ro.get(&"currency"), Some(&"BRL"));
        assert_eq!(ro.get(&"tax_rate"), Some(&"0.10"));
        assert!(ro.contains_key(&"currency"));
        assert!(!ro.contains_key(&"missing"));
        assert_eq!(ro.len(), 2);
    }

    #[test]
    fn broadcast_connect_flow() {
        let mut connector = BroadcastConnect::new();

        // 1. Inicializa regra
        connector.update_rule("threshold", 100);
        assert_eq!(connector.state().version(), 1);

        // 2. Lado keyed consome regra em modo read-only
        let accepted = connector.process_keyed(150, |value, ro| {
            let limit = ro.get(&"threshold").copied().unwrap_or(0);
            value > limit
        });
        assert!(accepted);

        // 3. Atualiza regra via broadcast
        connector.update_rule("threshold", 200);
        assert_eq!(connector.state().version(), 2);

        // 4. Lado keyed vê a regra mais recente imediatamente
        let accepted_now = connector.process_keyed(150, |value, ro| {
            let limit = ro.get(&"threshold").copied().unwrap_or(0);
            value > limit
        });
        assert!(!accepted_now);
    }

    #[test]
    fn connected_element_stream() {
        let mut connector = BroadcastConnect::new();

        let elements = vec![
            Connected::Broadcast(("rule_a", Some(50))),
            Connected::Keyed(30),
            Connected::Keyed(70),
            Connected::Broadcast(("rule_a", Some(80))),
            Connected::Keyed(70),
        ];

        let mut results = Vec::new();
        for elem in elements {
            if let Some(r) = connector.process_element(elem, |val, ro| {
                let limit = ro.get(&"rule_a").copied().unwrap_or(0);
                val >= limit
            }) {
                results.push(r);
            }
        }

        // Val 30 com limit 50 -> false
        // Val 70 com limit 50 -> true
        // Val 70 com limit 80 (atualizado) -> false
        assert_eq!(results, vec![false, true, false]);
    }
}
