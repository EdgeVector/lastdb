//! Deserialization for stored string tags whose semantics this reader must know.

// Keep the serialized enum and its schema unchanged. An unknown tag cannot be
// substituted with a default or safely rewritten by an older reader.
macro_rules! read_stored_enum {
    ($ty:ident, $label:literal, { $($tag:literal => $variant:ident),+ $(,)? }) => {
        impl<'de> serde::Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let tag = <String as serde::Deserialize>::deserialize(deserializer)?;
                match tag.as_str() {
                    $($tag => Ok(Self::$variant),)+
                    _ => Err(serde::de::Error::custom(format!(
                        "unrecognized stored {} needs a newer LastDB", $label
                    ))),
                }
            }
        }
    };
}
