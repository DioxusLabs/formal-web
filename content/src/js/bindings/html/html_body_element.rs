use crate::html::HTMLBodyElement;
use crate::webidl::bindings::{InterfaceDefinition, WebIdlInterface};

impl WebIdlInterface<crate::js::Types> for HTMLBodyElement {
    const NAME: &'static str = "HTMLBodyElement";

    fn parent_name() -> Option<&'static str> {
        Some("HTMLElement")
    }

    fn define_members(_def: &mut InterfaceDefinition<crate::js::Types>) {}
}
