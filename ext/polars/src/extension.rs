use std::any::Any;
use std::borrow::Cow;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::Arc;

use magnus::{IntoValue, Ruby, Value, value::Opaque, value::ReprValue};
use polars::prelude::PlFixedStateQuality;
use polars::prelude::extension::{register_extension_type, unregister_extension_type};
use polars_core::datatypes::DataType;
use polars_core::datatypes::extension::{ExtensionTypeFactory, ExtensionTypeImpl};

use crate::RbResult;
use crate::prelude::Wrap;
use crate::ruby::gvl::GvlExt;
use crate::ruby::utils::ArcValue;
use crate::ruby::utils::TryIntoValue;
use crate::utils::to_rb_err;

struct RbExtensionTypeFactory {
    cls: ArcValue,
}

#[derive(Clone)]
struct RbExtensionTypeImpl {
    name: String,
    display: String,
    metadata: Option<String>,
}

impl ExtensionTypeFactory for RbExtensionTypeFactory {
    fn create_type_instance(
        &self,
        name: &str,
        storage: &DataType,
        metadata: Option<&str>,
    ) -> Box<dyn ExtensionTypeImpl> {
        Ruby::attach(|rb| {
            let typ_obj = self
                .cls
                .0
                .into_value_with(rb)
                .funcall::<_, _, Value>(
                    "ext_from_params",
                    (
                        name,
                        Wrap(storage.clone()).try_into_value_with(rb).unwrap(),
                        metadata,
                    ),
                )
                .unwrap();

            let display = typ_obj.funcall("_string_repr", ()).unwrap();
            let metadata = typ_obj.funcall("ext_metadata", ()).unwrap();

            Box::new(RbExtensionTypeImpl {
                name: name.to_string(),
                display,
                metadata,
            })
        })
    }
}

impl ExtensionTypeImpl for RbExtensionTypeImpl {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.name)
    }

    fn serialize_metadata(&self) -> Option<Cow<'_, str>> {
        self.metadata.as_deref().map(Cow::Borrowed)
    }

    fn dyn_clone(&self) -> Box<dyn ExtensionTypeImpl> {
        Box::new(self.clone())
    }

    fn dyn_eq(&self, other: &dyn ExtensionTypeImpl) -> bool {
        let Some(other) = (other as &dyn Any).downcast_ref::<RbExtensionTypeImpl>() else {
            return false;
        };

        self.name == other.name && self.metadata == other.metadata
    }

    fn dyn_hash(&self) -> u64 {
        let mut hasher = PlFixedStateQuality::default().build_hasher();
        self.name.hash(&mut hasher);
        self.metadata.hash(&mut hasher);
        hasher.finish()
    }

    fn dyn_display(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.display)
    }

    fn dyn_debug(&self) -> Cow<'_, str> {
        if let Some(md) = &self.metadata {
            Cow::Owned(format!(
                "RbExtensionType(name='{}', metadata='{}')",
                self.name, md
            ))
        } else {
            Cow::Owned(format!("RbExtensionType(name='{}')", self.name))
        }
    }
}

pub fn _register_extension_type(name: String, cls: Option<Value>) -> RbResult<()> {
    register_extension_type(
        &name,
        cls.map(|c| {
            Arc::new(RbExtensionTypeFactory {
                cls: ArcValue::new(Opaque::from(c.clone())),
            }) as _
        }),
    )
    .map_err(to_rb_err)
}

pub fn _unregister_extension_type(name: String) -> RbResult<()> {
    unregister_extension_type(&name)
        .map(drop)
        .map_err(to_rb_err)
}
