//! An [`ObjectDiff`] kept as its JSON, as the diffs of jobs hold theirs: the
//! diff of two jobs of 2 MB has 500 000, which took 420 MB as structs.
//!
//! It can only be written as JSON, by `serde_json`: another serializer gets a
//! struct of `serde_json`'s own around the text.

use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::{RawValue, to_raw_value};

use crate::{DiffType, ObjectDiff};

/// The JSON of an [`ObjectDiff`], with its name and type.
#[derive(Debug, Clone, Deserialize)]
#[serde(from = "ObjectDiff")]
pub struct ObjectText {
    /// The object's name.
    pub name: String,
    /// `Added`, `Deleted` or `Edited`.
    pub r#type: DiffType,
    json: Box<RawValue>,
}

impl ObjectText {
    /// The JSON of the object.
    #[must_use]
    pub fn json(&self) -> &str {
        self.json.get()
    }
}

impl From<ObjectDiff> for ObjectText {
    fn from(o: ObjectDiff) -> Self {
        Self {
            json: to_raw_value(&o).unwrap_or_default(),
            name: o.name,
            r#type: o.r#type,
        }
    }
}

impl PartialEq for ObjectText {
    fn eq(&self, other: &Self) -> bool {
        self.json() == other.json()
    }
}

impl Serialize for ObjectText {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.json.serialize(s)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;

    // req: SCH-006 (an object of a diff is the same JSON as text and as struct)
    #[test]
    fn a_text_is_the_json_of_its_object() {
        let json = r#"{"Fields":null,"Name":"Update","Objects":[{"Fields":null,"Name":"a","Objects":null,"Type":"Added"}],"Type":"Edited"}"#;
        let object: ObjectDiff = serde_json::from_str(json).unwrap();
        assert_eq!(serde_json::to_string(&object).unwrap(), json);
        let text: ObjectText = serde_json::from_str(json).unwrap();
        assert_eq!(
            (text.name.as_str(), text.r#type.as_str()),
            ("Update", "Edited")
        );
        assert_eq!(text.json(), json);
        assert_eq!(serde_json::to_string(&text).unwrap(), json);
        assert_eq!(text, ObjectText::from(object.clone()));
        assert_ne!(text, object.objects.unwrap().remove(0));
    }
}
