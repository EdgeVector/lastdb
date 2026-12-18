//! Macros for request unions that one field selects.
//!
//! A union variant is a closed struct that carries its own literal tag field
//! (`action` or `op`). Serialization writes the variant struct as it is.
//! Deserialization reads the tag first and parses the whole object as that one
//! variant, so an error names the field that is wrong instead of "no variant
//! matched". The JSON Schema is a `oneOf` of the variant structs.

/// Define a union of closed structs selected by one string field.
///
/// ```ignore
/// tagged_union! {
///     /// Doc comment, also the schema description.
///     #[derive(Debug, Clone, PartialEq)]
///     pub enum DatabasesRequest by "action" {
///         List(DatabasesListRequest) = "list",
///     }
/// }
/// ```
macro_rules! tagged_union {
    (
        #[doc = $doc:literal]
        $(#[$meta:meta])*
        pub enum $name:ident by $tag:literal {
            $( $variant:ident($ty:ty) = $lit:literal ),+ $(,)?
        }
    ) => {
        #[doc = $doc]
        $(#[$meta])*
        // Wire unions hold one request or reply each; boxing a variant would only add an
        // allocation and change every construction site.
        #[allow(clippy::large_enum_variant)]
        pub enum $name {
            $( $variant($ty), )+
        }

        impl $name {
            /// Every tag value, in declaration order.
            pub const TAGS: &'static [&'static str] = &[$($lit),+];

            /// The tag value of this variant.
            #[must_use]
            pub const fn tag(&self) -> &'static str {
                match self {
                    $( Self::$variant(_) => $lit, )+
                }
            }
        }

        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                match self {
                    $( Self::$variant(inner) => serde::Serialize::serialize(inner, s), )+
                }
            }
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                use serde::de::Error as _;
                let value = <serde_json::Value as serde::Deserialize>::deserialize(d)?;
                let tag = match value.get($tag) {
                    Some(serde_json::Value::String(tag)) => tag.clone(),
                    Some(_) => return Err(D::Error::custom(concat!($tag, " must be a string"))),
                    None => return Err(D::Error::missing_field($tag)),
                };
                match tag.as_str() {
                    $(
                        $lit => <$ty as serde::Deserialize>::deserialize(value)
                            .map(Self::$variant)
                            .map_err(D::Error::custom),
                    )+
                    other => Err(D::Error::unknown_variant(other, Self::TAGS)),
                }
            }
        }

        #[cfg(feature = "schema")]
        impl schemars::JsonSchema for $name {
            fn schema_name() -> std::borrow::Cow<'static, str> {
                stringify!($name).into()
            }

            fn schema_id() -> std::borrow::Cow<'static, str> {
                concat!(module_path!(), "::", stringify!($name)).into()
            }

            fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
                let branches = vec![$( generator.subschema_for::<$ty>().to_value() ),+];
                schemars::Schema::try_from(serde_json::json!({
                    "description": $doc.trim(),
                    "oneOf": branches
                }))
                .expect("a union schema is a JSON object")
            }
        }
    };
}

pub(crate) use tagged_union;

/// One request type of an action union and the reply type that action answers with.
pub trait ActionRequest {
    /// The value of the tag field (`action`) that selects this request.
    const ACTION: &'static str;
    /// The success reply of this action.
    type Reply;
}

/// Implement [`ActionRequest`] for each request type and define a table of
/// `(action, request schema name, reply schema name)` rows. The OpenAPI generator
/// publishes the table, so a client maps each action to its request and reply types
/// without a hand-kept list.
macro_rules! action_replies {
    (
        $(#[$meta:meta])*
        pub const $table:ident;
        $( $req:ident = $lit:literal => $reply:ident ),+ $(,)?
    ) => {
        $(
            impl $crate::unions::ActionRequest for $req {
                const ACTION: &'static str = $lit;
                type Reply = $reply;
            }
        )+

        $(#[$meta])*
        pub const $table: &[(&str, &str, &str)] =
            &[$( ($lit, stringify!($req), stringify!($reply)) ),+];
    };
}

pub(crate) use action_replies;

/// Declare an action request union and its request/reply mapping from one list.
/// The reply union already owns its serialized shape. Its action replies are
/// listed below for the reply table and handler typing.
macro_rules! action_contract {
    (
        request {
            #[doc = $request_doc:literal]
            $(#[$request_meta:meta])*
            pub enum $request_union:ident by $tag_field:literal {
                $( $variant:ident($request:ident) = $tag:ident($action:literal) => $reply:ident as $reply_variant:ident ),+ $(,)?
            }
        }
        $(#[$table_meta:meta])*
        pub const $table:ident -> $reply_union:ident;
    ) => {
        $( $crate::define_literal_tag!(const $tag = $action); )+

        $crate::unions::tagged_union! {
            #[doc = $request_doc]
            $(#[$request_meta])*
            pub enum $request_union by $tag_field {
                $( $variant($request) = $action ),+
            }
        }

        impl $request_union {
            /// Decode the success type selected by the request. Untagged replies
            /// can share a wire shape, so decoding the whole union is ambiguous.
            pub fn decode_reply(&self, payload: &[u8]) -> serde_json::Result<$reply_union> {
                match self {
                    $( Self::$variant(_) => serde_json::from_slice::<$reply>(payload)
                        .map($reply_union::$reply_variant), )+
                }
            }
        }

        $crate::unions::action_replies! {
            $(#[$table_meta])*
            pub const $table;
            $( $request = $action => $reply ),+
        }
    };
}

pub(crate) use action_contract;
