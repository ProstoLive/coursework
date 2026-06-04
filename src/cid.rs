//! Content identificator

/// Структура Content identificator.
///
/// Это BLAKE3-хэш, вычисляемый исходя из содержимого записи. Благодаря нему достигается 2
/// особенности:
/// 1. Целостность. Если кто-то подменил данные, то хэши двух записей не совпадут
/// 2. Идемпотентность. Вне зависимостити от узла сети, хэши записей с одинаковым содержимым гарантированно совпадут
#[derive(Copy, Clone, Hash, Eq, PartialEq, Ord, PartialOrd)]
pub struct Cid([u8; 32]);

impl Cid {
    pub fn from_bytes(bytes: [u8; 32]) -> Self { Cid(bytes) }
    pub fn as_bytes(&self) -> &[u8; 32] { &self.0 }
}

impl serde::Serialize for Cid {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&hex::encode(&self.0))
    }
}

impl<'de> serde::Deserialize<'de> for Cid {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        let bytes = hex::decode(&s).map_err(serde::de::Error::custom)?;
        let arr: [u8; 32] = bytes.try_into()
            .map_err(|_| serde::de::Error::custom("CID must be 32 bytes"))?;
        Ok(Cid(arr))
    }
}

impl std::fmt::Debug for Cid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cid(")?;
        for b in &self.0[..4] {
            write!(f, "{:02x}", b)?;
        }
        write!(f, "…)")
    }
}

/// Функция вычисления [`Cid`].
/// 
/// Вычисление хэша выполняется по алгоритму BLAKE3 с предварительной сортировкой
/// [`crate::change::Change::prev_ids`](prev_ids). Это требуется для того, чтобы гарантировать одинаковый хэш вне зависимости
/// от порядка [`crate::change::Change::prev_ids`](prev_ids) в записи.
///
/// В хэш также добавляется длина `payload` для того, чтобы избежать атаки склейкой:
/// ```text
/// payload = "ab", author = "cde" -> hash("abcde")
/// payload = "abc", author = "de" -> hash("abcde")
/// ```
pub fn compute_cid(prev_ids: &[Cid], payload: &[u8], author: &[u8]) -> Cid {
    let mut hasher = blake3::Hasher::new();

    let mut sorted = prev_ids.to_vec();
    sorted.sort();

    hasher.update(&(sorted.len() as u64).to_le_bytes());
    for prev in &sorted {
        hasher.update(&prev.0);
    }
    
    hasher.update(&(payload.len() as u64).to_le_bytes());
    hasher.update(payload);
    hasher.update(author);

    Cid(*hasher.finalize().as_bytes())
}
