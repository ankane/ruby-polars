use std::sync::Arc;

use magnus::{Error, IntoValue, Ruby, Value, value::Opaque};
use polars::error::PolarsError;

use crate::RbResult;
use crate::ruby::gvl::GvlExt;

pub(crate) fn to_pl_err(e: Error) -> PolarsError {
    PolarsError::ComputeError(e.to_string().into())
}

#[derive(Clone)]
pub struct ArcValue(pub Arc<Opaque<Value>>);

impl ArcValue {
    pub fn new(value: Opaque<Value>) -> Self {
        let ob = Arc::new(value);
        Ruby::get().unwrap().gc_register_address(&*ob);
        Self(ob)
    }
}

impl Drop for ArcValue {
    fn drop(&mut self) {
        Ruby::attach2(|rb| rb.gc_unregister_address(&*self.0));
    }
}

pub trait TryIntoValue {
    fn try_into_value_with(self, ruby: &Ruby) -> RbResult<Value>;
}

impl<T: IntoValue> TryIntoValue for T {
    fn try_into_value_with(self, ruby: &Ruby) -> RbResult<Value> {
        Ok(self.into_value_with(ruby))
    }
}
