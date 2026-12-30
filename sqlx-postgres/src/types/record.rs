use sqlx_core::bytes::{Buf, Bytes};

use crate::decode::Decode;
use crate::encode::Encode;
use crate::error::{mismatched_types, BoxDynError};
use crate::type_info::TypeInfo;
use crate::type_info::{PgType, PgTypeKind};
use crate::types::Oid;
use crate::types::Type;
use crate::{PgArgumentBuffer, PgTypeInfo, PgValue, PgValueFormat, PgValueRef, Postgres};
use sqlx_core::Either;
use sqlx_core::value::Value;
use sqlx_core::error::UnexpectedNullError;

#[doc(hidden)]
pub struct PgRecordEncoder<'a> {
    buf: &'a mut PgArgumentBuffer,
    off: usize,
    num: u32,
}

impl<'a> PgRecordEncoder<'a> {
    #[doc(hidden)]
    pub fn new(buf: &'a mut PgArgumentBuffer) -> Self {
        let off = buf.len();

        // reserve space for a field count
        buf.extend(&(0_u32).to_be_bytes());

        Self { buf, off, num: 0 }
    }

    #[doc(hidden)]
    pub fn finish(&mut self) {
        // fill in the record length
        self.buf[self.off..(self.off + 4)].copy_from_slice(&self.num.to_be_bytes());
    }

    #[doc(hidden)]
    pub fn encode<'q, T>(&mut self, value: T) -> Result<&mut Self, BoxDynError>
    where
        'a: 'q,
        T: Encode<'q, Postgres> + Type<Postgres>,
    {
        let ty = value.produces().unwrap_or_else(T::type_info);

        if let Some(oid) = ty.oid() {
            self.buf.extend(oid.0.to_be_bytes())
        } else {
            self.buf.push_hole(ty);
        }

        self.buf.encode(value)?;
        self.num += 1;

        Ok(self)
    }
}

// Need this because of the Text/Binary divergence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Iteration {
    Elements(u32),
    // false when iteration has elements remaining, true otherwise.
    UntilFinal(bool),
}

#[doc(hidden)]
pub struct PgRecordDecoder<'r> {
    buf: &'r [u8],
    typ: PgTypeInfo,
    fmt: PgValueFormat,
    ind: usize,
    iteration: Iteration,
}

impl<'r> PgRecordDecoder<'r> {
    #[doc(hidden)]
    pub fn new(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        let fmt = value.format();
        let mut buf = value.as_bytes()?;
        let typ = value.type_info;

        let iteration = match fmt {
            PgValueFormat::Binary => {
                Iteration::Elements(buf.get_u32())
            }

            PgValueFormat::Text => {
                // remove the enclosing `(` .. `)`
                buf = &buf[1..(buf.len() - 1)];
                Iteration::UntilFinal(false)
            }
        };

        Ok(Self {
            buf,
            fmt,
            typ,
            ind: 0,
            iteration,
        })
    }

    #[doc(hidden)]
    pub fn try_decode<T>(&mut self) -> Result<T, BoxDynError>
    where
        T: for<'a> Decode<'a, Postgres> + Type<Postgres>,
    {
        if self.buf.is_empty() {
            return Err(format!("no field `{0}` found on record", self.ind).into());
        }

        let next_pg_value = self.try_next_pg_value()?;
        match next_pg_value {
            Some(Either::Left(pg_value)) => Ok(T::decode(pg_value.as_ref())?),
            Some(Either::Right(pg_value_ref)) => Ok(T::decode(pg_value_ref)?),
            // This conforms to the existing pattern of the decoding of a record
            // being driven by the fields in a generated Decode macro.
            None => Err(UnexpectedNullError.into()),
        }
    }

    pub fn try_next_pg_value(&mut self) -> Result<Option<Either<PgValue, PgValueRef<'r>>>, BoxDynError>
    {
        match (self.fmt, self.iteration) {
            (PgValueFormat::Binary, Iteration::Elements(elements_len)) => {
                if self.ind >= elements_len as usize {
                    return Ok(None);
                }
                let element_type_oid = Oid(self.buf.get_u32());
                let element_type_opt = self.find_type_info(&self.typ, element_type_oid)?;

                let element_type =
                    element_type_opt
                        .ok_or_else(|| BoxDynError::from(format!("custom types in records are not fully supported yet: failed to retrieve type info for field {} with type oid {}", self.ind, element_type_oid.0)))?;

                self.ind += 1;

                let non_null = PgValueRef::get(&mut self.buf, self.fmt, element_type)
                    .inspect_err(|e| println!("in try_next_pg_value {e:?}"))?;
                Ok(Some(Either::Right(non_null)))
            }

            (PgValueFormat::Text, Iteration::UntilFinal(true)) => Ok(None),
            (PgValueFormat::Text, Iteration::UntilFinal(false)) => {
                let mut element = String::new();
                let mut quoted = false;
                let mut in_quotes = false;
                let mut in_escape = false;
                let mut prev_ch = '\0';

                while !self.buf.is_empty() {
                    let ch = self.buf.get_u8() as char;
                    match ch {
                        _ if in_escape => {
                            element.push(ch);
                            in_escape = false;
                        }

                        '"' if in_quotes => {
                            in_quotes = false;
                        }

                        '"' => {
                            in_quotes = true;
                            quoted = true;

                            if prev_ch == '"' {
                                element.push('"')
                            }
                        }

                        '\\' if !in_escape => {
                            in_escape = true;
                        }

                        ',' if !in_quotes => break,

                        _ => {
                            element.push(ch);
                        }
                    }
                    prev_ch = ch;
                }

                if self.buf.is_empty() {
                    self.iteration = Iteration::UntilFinal(true);
                }

                let buf = if element.is_empty() && !quoted {
                    // completely empty input means NULL
                    None
                } else {
                    Some(Bytes::from_owner(element))
                };

                // NOTE: we do not call [`accepts`] or give a chance to from a user as
                //       TEXT sequences are not strongly typed

                Ok(Some(Either::Left(PgValue {
                    // NOTE: We pass `0` as the type ID because we don't have a reasonable value
                    //       we could use.
                    type_info: PgTypeInfo::with_oid(Oid(0)),
                    format: self.fmt,
                    value: buf.map(|b| b.into()),
                })))
            }

            other => Err(format!("{other:?} does not make sense").into())
        }
    }

    fn find_type_info(
        &self,
        typ: &PgTypeInfo,
        oid: Oid,
    ) -> Result<Option<PgTypeInfo>, BoxDynError> {
        match typ.kind() {
            PgTypeKind::Simple if typ.0 == PgType::Record => Ok(PgTypeInfo::try_from_oid(oid)),
            PgTypeKind::Composite(fields) => {
                let ty = fields[self.ind].1.clone();
                if ty.0.oid() != oid {
                    return Err("unexpected mismatch of composite type information".into());
                }

                Ok(Some(ty))
            }
            PgTypeKind::Domain(domain) => self.find_type_info(domain, oid),
            _ => Err("unexpected custom type being decoded as a composite type".into()),
        }
    }
}
