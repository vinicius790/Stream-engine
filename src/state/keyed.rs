//! Estado indexado por chave — HashMap em memória (single-node MVP).
//!
//! Implementação canônica do In-Memory Keyed State Backend conforme
//! o Plano Mestre (Parte VIII) e requisito `AC-STATE-FILE`.
//!
//! Provê:
//! - [`KeyedState<K, V>`]: repositório indexado em memória particionado por chave com acesso $O(1)$.
//! - [`ValueState<V>`]: wrapper individual de valor particionado com semântica get/set/clear (estilo Flink).

use serde::Serialize;
use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;
use std::ops::Index;

/// Wrapper individual de estado de valor com semântica get/set/clear
/// análogo ao `ValueState` do Apache Flink.
///
/// Encapsula um valor opcional associado ao contexto ativo (chave ou partição),
/// permitindo consulta, substituição, mutação in-place e descarte.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ValueState<V> {
    value: Option<V>,
}

impl<V> Default for ValueState<V> {
    fn default() -> Self {
        Self { value: None }
    }
}

impl<V> ValueState<V> {
    /// Cria um novo `ValueState` vazio.
    pub fn new() -> Self {
        Self { value: None }
    }

    /// Cria um novo `ValueState` inicializado com um valor.
    pub fn from_value(value: V) -> Self {
        Self { value: Some(value) }
    }

    /// Retorna uma referência ao valor atual, ou `None` se não definido.
    pub fn get(&self) -> Option<&V> {
        self.value.as_ref()
    }

    /// Retorna uma referência mutável ao valor atual, permitindo mutação in-place.
    pub fn get_mut(&mut self) -> Option<&mut V> {
        self.value.as_mut()
    }

    /// Define ou substitui o valor contido.
    pub fn set(&mut self, value: V) {
        self.value = Some(value);
    }

    /// Atualiza o valor contido (alias idiomático compatível com Flink).
    pub fn update(&mut self, value: V) {
        self.set(value);
    }

    /// Limpa o valor contido, redefinindo o estado para vazio.
    pub fn clear(&mut self) {
        self.value = None;
    }

    /// Extrai o valor contido deixando o estado como vazio (`None`).
    pub fn take(&mut self) -> Option<V> {
        self.value.take()
    }

    /// Retorna `true` se o estado estiver vazio.
    pub fn is_empty(&self) -> bool {
        self.value.is_none()
    }

    /// Retorna `true` se houver um valor definido.
    pub fn is_some(&self) -> bool {
        self.value.is_some()
    }

    /// Consome o wrapper retornando a opção interna.
    pub fn into_inner(self) -> Option<V> {
        self.value
    }
}

/// Estado particionado por chave mantido em memória via `HashMap` para acesso $O(1)$.
///
/// Implementa as operações canônicas de backend de estado particionado:
/// `get`, `get_mut`, `insert`, `remove`, `clear`, `len`, `is_empty`, além de
/// iteração e serialização JSON.
///
/// `PartialEq`/`Eq` são implementados manualmente porque comparar `HashMap`
/// exige `K: Eq + Hash` (o `derive` só exigiria `K: PartialEq`).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(bound(deserialize = "K: serde::Deserialize<'de> + Eq + Hash, V: serde::Deserialize<'de>"))]
pub struct KeyedState<K, V> {
    data: HashMap<K, V>,
}

impl<K, V> PartialEq for KeyedState<K, V>
where
    K: Eq + Hash,
    V: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.data == other.data
    }
}

impl<K, V> Eq for KeyedState<K, V>
where
    K: Eq + Hash,
    V: Eq,
{
}

impl<K, V> Default for KeyedState<K, V> {
    fn default() -> Self {
        Self {
            data: HashMap::new(),
        }
    }
}

impl<K, V> KeyedState<K, V> {
    /// Cria uma nova instância de `KeyedState` vazia.
    pub fn new() -> Self {
        Self {
            data: HashMap::new(),
        }
    }

    /// Cria uma nova instância pré-alocando capacidade para ao menos `capacity` chaves.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            data: HashMap::with_capacity(capacity),
        }
    }

    /// Retorna o número de pares chave-valor armazenados.
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Retorna `true` se não houver nenhuma chave armazenada.
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Limpa todo o estado em memória, removendo todas as chaves.
    pub fn clear_all(&mut self) {
        self.data.clear();
    }

    /// Consome o `KeyedState` e retorna o `HashMap` subjacente.
    pub fn into_inner(self) -> HashMap<K, V> {
        self.data
    }

    /// Retorna uma referência ao `HashMap` subjacente.
    pub fn as_map(&self) -> &HashMap<K, V> {
        &self.data
    }

    /// Retorna uma referência mutável ao `HashMap` subjacente.
    pub fn as_map_mut(&mut self) -> &mut HashMap<K, V> {
        &mut self.data
    }

    /// Iterador de referências imutáveis sobre `(&K, &V)`.
    pub fn iter(&self) -> std::collections::hash_map::Iter<'_, K, V> {
        self.data.iter()
    }

    /// Iterador de referências mutáveis sobre `(&K, &mut V)`.
    pub fn iter_mut(&mut self) -> std::collections::hash_map::IterMut<'_, K, V> {
        self.data.iter_mut()
    }

    /// Iterador sobre as chaves armazenadas.
    pub fn keys(&self) -> std::collections::hash_map::Keys<'_, K, V> {
        self.data.keys()
    }

    /// Iterador sobre os valores armazenados.
    pub fn values(&self) -> std::collections::hash_map::Values<'_, K, V> {
        self.data.values()
    }

    /// Iterador mutável sobre os valores armazenados.
    pub fn values_mut(&mut self) -> std::collections::hash_map::ValuesMut<'_, K, V> {
        self.data.values_mut()
    }

    /// Retém apenas os elementos que satisfazem o predicado especificado.
    pub fn retain<F>(&mut self, f: F)
    where
        F: FnMut(&K, &mut V) -> bool,
    {
        self.data.retain(f);
    }

    /// Retorna uma visão autoreferenciada compatível com chamadas legadas `state.value_state().iter()`.
    pub fn value_state(&self) -> &Self {
        self
    }

    /// Retorna uma visão mutável autoreferenciada compatível com chamadas legadas.
    pub fn value_state_mut(&mut self) -> &mut Self {
        self
    }
}

impl<K, V> KeyedState<K, V>
where
    K: Eq + Hash,
{
    /// Recupera uma referência imutável ao valor associado à chave `key`, se existir.
    pub fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.data.get(key)
    }

    /// Recupera uma referência mutável ao valor associado à chave `key`, se existir.
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.data.get_mut(key)
    }

    /// Insere ou substitui o valor associado à chave `key`.
    /// Retorna o valor anterior se a chave já existia.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.data.insert(key, value)
    }

    /// Limpa o estado de uma chave (semântica de `ValueState.clear()` do Flink
    /// no contexto da chave), retornando o valor removido. Para esvaziar todo o
    /// estado use [`KeyedState::clear_all`].
    pub fn clear<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.data.remove(key)
    }

    /// Atualiza o valor associado à chave (alias de conveniência para `insert`).
    pub fn update(&mut self, key: K, value: V) {
        self.data.insert(key, value);
    }

    /// Remove a chave `key` do estado, retornando o valor associado, se presente.
    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.data.remove(key)
    }

    /// Verifica se a chave `key` está presente no estado.
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.data.contains_key(key)
    }

    /// Obtém uma cópia do estado de um valor individual via wrapper [`ValueState`].
    pub fn get_value_state<Q>(&self, key: &Q) -> ValueState<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
        V: Clone,
    {
        match self.get(key) {
            Some(v) => ValueState::from_value(v.clone()),
            None => ValueState::new(),
        }
    }

    /// Sincroniza um [`ValueState`] de volta para a chave informada:
    /// se `state` possuir valor, realiza `insert`; caso contrário, realiza `remove`.
    pub fn set_value_state(&mut self, key: K, state: ValueState<V>) {
        if let Some(val) = state.into_inner() {
            self.insert(key, val);
        } else {
            self.remove(&key);
        }
    }
}

impl<K, V> From<HashMap<K, V>> for KeyedState<K, V> {
    fn from(data: HashMap<K, V>) -> Self {
        Self { data }
    }
}

impl<K, V> FromIterator<(K, V)> for KeyedState<K, V>
where
    K: Eq + Hash,
{
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        Self {
            data: HashMap::from_iter(iter),
        }
    }
}

impl<K, V> Extend<(K, V)> for KeyedState<K, V>
where
    K: Eq + Hash,
{
    fn extend<T: IntoIterator<Item = (K, V)>>(&mut self, iter: T) {
        self.data.extend(iter);
    }
}

impl<K, V> IntoIterator for KeyedState<K, V> {
    type Item = (K, V);
    type IntoIter = std::collections::hash_map::IntoIter<K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.data.into_iter()
    }
}

impl<'a, K, V> IntoIterator for &'a KeyedState<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = std::collections::hash_map::Iter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.data.iter()
    }
}

impl<'a, K, V> IntoIterator for &'a mut KeyedState<K, V> {
    type Item = (&'a K, &'a mut V);
    type IntoIter = std::collections::hash_map::IterMut<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.data.iter_mut()
    }
}

impl<K, Q, V> Index<&Q> for KeyedState<K, V>
where
    K: Eq + Hash + Borrow<Q>,
    Q: Hash + Eq + ?Sized,
{
    type Output = V;

    fn index(&self, key: &Q) -> &Self::Output {
        self.data.get(key).expect("Key not found in KeyedState")
    }
}

impl<K, V> KeyedState<K, V>
where
    K: Serialize,
    V: Serialize,
{
    /// Serializa o estado indexado em JSON legível.
    ///
    /// Objetos JSON só aceitam chaves string: chaves que serializam como
    /// string JSON são usadas diretamente (`"a"`); as demais usam sua
    /// representação JSON textual (ex.: `42`, `[1,2]`). Chaves ordenadas
    /// (`BTreeMap`) para saída determinística.
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        let map = self
            .data
            .iter()
            .map(|(k, v)| {
                let key = match serde_json::to_value(k)? {
                    serde_json::Value::String(s) => s,
                    other => other.to_string(),
                };
                Ok((key, v))
            })
            .collect::<Result<std::collections::BTreeMap<String, &V>, serde_json::Error>>()?;
        serde_json::to_string_pretty(&map)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_value_state_lifecycle() {
        let mut vs: ValueState<i64> = ValueState::new();
        assert!(vs.is_empty());
        assert!(!vs.is_some());
        assert_eq!(vs.get(), None);

        vs.set(10);
        assert!(!vs.is_empty());
        assert!(vs.is_some());
        assert_eq!(vs.get(), Some(&10));

        if let Some(val) = vs.get_mut() {
            *val += 5;
        }
        assert_eq!(vs.get(), Some(&15));

        vs.update(42);
        assert_eq!(vs.get(), Some(&42));

        let taken = vs.take();
        assert_eq!(taken, Some(42));
        assert!(vs.is_empty());

        let vs_init = ValueState::from_value("ready".to_string());
        assert_eq!(vs_init.get(), Some(&"ready".to_string()));

        let mut vs_clear = ValueState::from_value(100);
        vs_clear.clear();
        assert!(vs_clear.is_empty());
        assert_eq!(vs_clear.into_inner(), None);
    }

    #[test]
    fn test_keyed_state_crud_operations() {
        let mut state: KeyedState<String, i64> = KeyedState::new();
        assert!(state.is_empty());
        assert_eq!(state.len(), 0);

        // Inserção O(1)
        assert_eq!(state.insert("user_1".to_string(), 100), None);
        assert_eq!(state.insert("user_2".to_string(), 200), None);
        assert_eq!(state.len(), 2);
        assert!(!state.is_empty());

        // Consulta
        assert!(state.contains_key("user_1"));
        assert_eq!(state.get("user_1"), Some(&100));
        assert_eq!(state.get("user_3"), None);

        // Mutação in-place via get_mut
        if let Some(val) = state.get_mut("user_1") {
            *val += 50;
        }
        assert_eq!(state.get("user_1"), Some(&150));

        // Substituição retornando valor anterior
        let prev = state.insert("user_1".to_string(), 300);
        assert_eq!(prev, Some(150));
        assert_eq!(state.get("user_1"), Some(&300));

        // Update alias
        state.update("user_3".to_string(), 400);
        assert_eq!(state.get("user_3"), Some(&400));
        assert_eq!(state.len(), 3);

        // Remoção
        let removed = state.remove("user_2");
        assert_eq!(removed, Some(200));
        assert_eq!(state.len(), 2);
        assert!(!state.contains_key("user_2"));
        assert_eq!(state.remove("user_2"), None);

        // Limpeza por chave e total
        assert_eq!(state.clear("user_3"), Some(400));
        assert_eq!(state.len(), 1);
        state.clear_all();
        assert!(state.is_empty());
        assert_eq!(state.len(), 0);
        assert_eq!(state.get("user_1"), None);
    }

    #[test]
    fn test_keyed_state_value_state_bridge() {
        let mut state: KeyedState<String, String> = KeyedState::new();
        state.insert("session".to_string(), "active".to_string());

        // Extrai ValueState
        let mut vs = state.get_value_state("session");
        assert_eq!(vs.get(), Some(&"active".to_string()));

        // Modifica ValueState e sincroniza de volta
        vs.set("closed".to_string());
        state.set_value_state("session".to_string(), vs);
        assert_eq!(state.get("session"), Some(&"closed".to_string()));

        // Limpa ValueState e sincroniza de volta (resulta em remoção)
        let mut vs_empty = state.get_value_state("session");
        vs_empty.clear();
        state.set_value_state("session".to_string(), vs_empty);
        assert_eq!(state.get("session"), None);
        assert!(!state.contains_key("session"));
    }

    #[test]
    fn test_keyed_state_iterators_and_traits() {
        let mut state: KeyedState<i32, i32> =
            KeyedState::from_iter(vec![(1, 10), (2, 20), (3, 30)]);
        assert_eq!(state.len(), 3);

        // Index
        assert_eq!(state[&1], 10);

        // Iter mutável dobrando valores
        for (_k, v) in state.iter_mut() {
            *v *= 2;
        }
        assert_eq!(state[&1], 20);
        assert_eq!(state[&2], 40);
        assert_eq!(state[&3], 60);

        // Retain
        state.retain(|k, _v| *k > 1);
        assert_eq!(state.len(), 2);
        assert_eq!(state.get(&1), None);
        assert_eq!(state.get(&2), Some(&40));

        // Value_state backwards compatibility
        let keys: Vec<_> = state.value_state().iter().map(|(k, _)| *k).collect();
        assert!(keys.contains(&2));
        assert!(keys.contains(&3));
    }

    #[test]
    fn test_serialization_roundtrip() {
        let mut state: KeyedState<String, i32> = KeyedState::new();
        state.insert("a".to_string(), 1);
        state.insert("b".to_string(), 2);

        let json_str = state.to_json().expect("to_json should succeed");
        assert!(json_str.contains("\"a\""));
        assert!(json_str.contains("\"b\""));

        // Serde roundtrip direto
        let serialized = serde_json::to_string(&state).expect("serialize keyed state");
        let deserialized: KeyedState<String, i32> =
            serde_json::from_str(&serialized).expect("deserialize keyed state");
        assert_eq!(state, deserialized);

        // Serde ValueState
        let vs = ValueState::from_value(99);
        let vs_json = serde_json::to_string(&vs).expect("serialize value state");
        let vs_deser: ValueState<i32> =
            serde_json::from_str(&vs_json).expect("deserialize value state");
        assert_eq!(vs, vs_deser);
    }
}
