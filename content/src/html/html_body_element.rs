use std::{cell::RefCell, rc::Rc};

use blitz_dom::BaseDocument;
use blitz_traits::NodeId;

use crate::html::HTMLElement;
use crate::js::Types;
use js_engine::{ExecutionContext, gc_struct};

/// <https://html.spec.whatwg.org/#the-body-element>
#[gc_struct]
pub struct HTMLBodyElement {
    /// <https://html.spec.whatwg.org/#htmlelement>
    pub html_element: HTMLElement,
}

impl HTMLBodyElement {
    pub fn new(
        document: Rc<RefCell<BaseDocument>>,
        node_id: NodeId,
        ec: &mut dyn ExecutionContext<Types>,
    ) -> Self {
        Self {
            html_element: HTMLElement::new(document, node_id, ec),
        }
    }
}
