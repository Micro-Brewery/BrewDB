//! Vortex ScalarValue protobuf subset for constants and frame-of-reference.
use super::*;
#[derive(Message)]
struct Scalar {
    #[prost(oneof = "Kind", tags = "1,2,3,4,7,8")]
    kind: Option<Kind>,
}
#[derive(prost::Oneof)]
enum Kind {
    #[prost(int32, tag = "1")]
    Null(i32),
    #[prost(bool, tag = "2")]
    Bool(bool),
    #[prost(sint64, tag = "3")]
    Signed(i64),
    #[prost(uint64, tag = "4")]
    Unsigned(u64),
    #[prost(string, tag = "7")]
    Text(String),
    #[prost(bytes, tag = "8")]
    Bytes(Vec<u8>),
}
pub(super) fn encode(value: &ScalarValue) -> BrewResult<Vec<u8>> {
    use ScalarValue as S;
    let kind = match value {
        S::Null(_) => Kind::Null(0),
        S::Bool(v) => Kind::Bool(*v),
        S::Int32(v) => Kind::Signed((*v).into()),
        S::Int64(v) => Kind::Signed(*v),
        S::UInt32(v) => Kind::Unsigned((*v).into()),
        S::UInt64(v) => Kind::Unsigned(*v),
        S::Utf8(v) => Kind::Text(v.clone()),
        S::Binary(v) => Kind::Bytes(v.clone()),
        _ => return Err(BrewError::unsupported("unsupported scalar type")),
    };
    Ok(Scalar { kind: Some(kind) }.encode_to_vec())
}
pub(super) fn decode(data: &[u8], ty: &Type, nullable: bool) -> BrewResult<ScalarValue> {
    use ScalarValue as S;
    Ok(match (proto::<Scalar>(data)?.kind.ok_or_else(bad)?, ty) {
        (Kind::Null(0), _) if nullable => S::Null(ty.clone()),
        (Kind::Bool(v), Type::Bool) => S::Bool(v),
        (Kind::Signed(v), Type::Int32) => S::Int32(v.try_into().map_err(|_| bad())?),
        (Kind::Signed(v), Type::Int64) => S::Int64(v),
        (Kind::Unsigned(v), Type::UInt32) => S::UInt32(v.try_into().map_err(|_| bad())?),
        (Kind::Unsigned(v), Type::UInt64) => S::UInt64(v),
        (Kind::Text(v), Type::Utf8) => S::Utf8(v),
        (Kind::Bytes(v), Type::Binary) => S::Binary(v),
        _ => return Err(bad()),
    })
}
