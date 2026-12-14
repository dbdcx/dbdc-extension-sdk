//! How values travel as bytes: plan data from planning to execution, and arguments, results and shared state between
//! instances. They are JSON, which only the extension itself writes and reads: the host does not look into it.

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::runtime::Error;

/// What can travel: everything that serde can serialize and deserialize. As JSON, so floats must be finite, and the keys
/// of maps strings or numbers.
pub trait Transfer: Serialize + DeserializeOwned + 'static {}

impl<T: Serialize + DeserializeOwned + 'static> Transfer for T {}

pub(super) fn encode(value: &impl Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(value).map_err(|e| Error::new(format!("a value cannot be serialized: {e}")))
}

pub(super) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(bytes).map_err(|e| Error::new(format!("a serialized value is invalid: {e}")))
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;

    #[test]
    fn values_arrive_as_they_were() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        enum Part {
            First(Vec<u8>),
            Chunk { url: String, rows: Option<u64> },
        }
        let parts = vec![
            Part::First(vec![1, 2]),
            Part::Chunk {
                url: "https://a".to_owned(),
                rows: Some(u64::MAX),
            },
        ];
        assert_eq!(decode::<Vec<Part>>(&encode(&parts).unwrap()).unwrap(), parts);
        decode::<()>(&encode(&()).unwrap()).unwrap();
    }

    #[test]
    fn floats_are_exact() {
        // Without the feature float_roundtrip of serde_json, some differ in the last bit
        let mut bits = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..10_000 {
            bits = bits.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            let float = f64::from_bits(bits);
            if float.is_finite() {
                assert_eq!(decode::<f64>(&encode(&float).unwrap()).unwrap().to_bits(), bits);
            }
        }
    }

    #[test]
    fn other_bytes_are_refused() {
        assert!(decode::<u32>(&encode(&"7").unwrap()).is_err(), "another type");
        assert!(decode::<Vec<u8>>(b"[1, 2").is_err(), "cut off");
    }
}
