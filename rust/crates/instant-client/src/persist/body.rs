//! What a waiting write holds, as one value of its row.
//!
//! ```text
//!   the steps it is sent as ──┐
//!   the slots they set ───────┼─▶ one text ──deflate──▶ outbox.body
//!   what its host made it of ─┘
//! ```
//!
//! The three name the same ids and attributes over and over. In tables of
//! their own they were three trees, a page or two of each for a write made
//! and again for a write done with. Together, the 9,100 bytes of a transcript
//! line's are some 1,500: a row that lies whole on a page with others.

use std::collections::BTreeMap;
use std::ops::Range;

use miniz_oxide::deflate::compress_to_vec;

use super::inflate::inflate;
use super::outbox::Slot;

/// How hard a body is pressed: the fastest there is. The usual level makes
/// it a sixteenth smaller for half as much time again.
const LEVEL: u8 = 1;

/// A text this short is kept as it is.
const SHORT: usize = 128;

/// The first byte says how the text is kept, and four more how long it is.
const PLAIN: u8 = 0;
const DEFLATED: u8 = 1;
const HEAD: usize = 5;

/// Each of the three says its length first. This one says there is none.
const NONE: u32 = u32::MAX;

/// Put a write's three texts together. Of two slots that are the same one
/// (an entity and a facet) the last says what it holds.
pub(super) fn pack<'s>(steps: &str, slots: impl IntoIterator<Item = &'s Slot>, host: Option<&str>) -> Vec<u8> {
    let slots: BTreeMap<(&str, &str), Option<&str>> = slots
        .into_iter()
        .map(|slot| ((slot.entity.as_str(), slot.facet.as_str()), slot.said.as_deref()))
        .collect();
    let slots: Vec<(&str, &str, Option<&str>)> =
        slots.into_iter().map(|((entity, facet), said)| (entity, facet, said)).collect();
    let slots = serde_json::json!(slots).to_string();

    let mut text = Vec::with_capacity(12 + steps.len() + slots.len() + host.map_or(0, str::len));
    text.extend_from_slice(&(steps.len() as u32).to_le_bytes());
    text.extend_from_slice(&(slots.len() as u32).to_le_bytes());
    text.extend_from_slice(&host.map_or(NONE, |host| host.len() as u32).to_le_bytes());
    text.extend_from_slice(steps.as_bytes());
    text.extend_from_slice(slots.as_bytes());
    text.extend_from_slice(host.unwrap_or_default().as_bytes());

    let deflated = (text.len() > SHORT).then(|| compress_to_vec(&text, LEVEL)).filter(|d| d.len() < text.len());
    let (kind, kept) = match &deflated {
        Some(deflated) => (DEFLATED, deflated),
        None => (PLAIN, &text),
    };
    let mut packed = Vec::with_capacity(HEAD + kept.len());
    packed.push(kind);
    packed.extend_from_slice(&(text.len() as u32).to_le_bytes());
    packed.extend_from_slice(kept);
    packed
}

/// A body read back.
pub(super) struct Body {
    text: Vec<u8>,
    steps: Range<usize>,
    slots: Range<usize>,
    host: Option<Range<usize>>,
}

/// The number that starts at `at`.
fn number(bytes: &[u8], at: usize) -> Result<u32, String> {
    let four = bytes.get(at..at + 4).ok_or("it ends early")?;
    Ok(u32::from_le_bytes([four[0], four[1], four[2], four[3]]))
}

impl Body {
    /// Read what [`pack`] made. The error says what is wrong with it.
    pub(super) fn read(packed: &[u8]) -> Result<Body, String> {
        let length = number(packed, 1)? as usize;
        let kept = &packed[HEAD..];
        let text = match packed[0] {
            PLAIN if kept.len() == length => kept.to_vec(),
            PLAIN => return Err("it is not as long as it says".into()),
            DEFLATED => inflate(kept, length)?,
            other => return Err(format!("it is kept in a way this build does not know ({other})")),
        };
        let mut at = 12;
        let mut next = |length: u32| {
            let from = at;
            at += length as usize;
            let range = from..at;
            match text.get(range.clone()).map(std::str::from_utf8) {
                Some(Ok(_)) => Ok(range),
                Some(Err(_)) => Err("it is not text".to_string()),
                None => Err("it ends early".to_string()),
            }
        };
        let steps = next(number(&text, 0)?)?;
        let slots = next(number(&text, 4)?)?;
        let host = match number(&text, 8)? {
            NONE => None,
            length => Some(next(length)?),
        };
        Ok(Body { text, steps, slots, host })
    }

    fn text(&self, range: &Range<usize>) -> &str {
        std::str::from_utf8(&self.text[range.clone()]).unwrap_or_default()
    }

    /// The steps the write is sent as.
    pub(super) fn steps(&self) -> &str {
        self.text(&self.steps)
    }

    /// The slots they set, each once, by entity and facet.
    pub(super) fn slots(&self) -> Result<Vec<Slot>, String> {
        let slots: Vec<(String, String, Option<String>)> =
            serde_json::from_str(self.text(&self.slots)).map_err(|error| error.to_string())?;
        Ok(slots.into_iter().map(|(entity, facet, said)| Slot { entity, facet, said }).collect())
    }

    /// The text its host made it from, when it gave one.
    pub(super) fn host(&self) -> Option<&str> {
        self.host.as_ref().map(|range| self.text(range))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a_line() -> (String, Vec<Slot>, String) {
        let entity = "5f0c1f6e-0a5b-4d0b-9a55-6b1d3b9f2c01";
        let fields = ["id", "text", "speaker", "startedAt", "endedAt", "revision", "language", "words"];
        let steps: Vec<_> = fields
            .iter()
            .map(|field| serde_json::json!(["add-triple", entity, format!("lines/{field}"), format!("a {field}")]))
            .collect();
        let slots = fields
            .iter()
            .map(|field| Slot::new(entity, format!("lines/{field}")).saying(Some(format!("\"a {field}\""))))
            .collect();
        let host: Vec<_> = fields
            .iter()
            .map(|field| {
                serde_json::json!({"insert": {"_0": {
                    "attributeID": format!("lines/{field}"), "entityID": entity,
                    "txTime": {"milliseconds": 1_700_000_000_000_i64}, "value": {"string": {"_0": format!("a {field}")}}
                }}})
            })
            .collect();
        (serde_json::json!(steps).to_string(), slots, serde_json::json!(host).to_string())
    }

    #[test]
    fn what_a_write_holds_comes_back_as_it_was_given_and_takes_a_fraction_of_the_room() {
        let (steps, slots, host) = a_line();
        let packed = pack(&steps, &slots, Some(&host));
        let body = Body::read(&packed).expect("a body");
        assert_eq!(body.steps(), steps);
        assert_eq!(body.host(), Some(host.as_str()));
        let mut sorted = slots.clone();
        sorted.sort_by(|a, b| (&a.entity, &a.facet).cmp(&(&b.entity, &b.facet)));
        assert_eq!(body.slots().expect("slots"), sorted);
        let given = steps.len() + host.len();
        assert!(packed.len() * 4 < given, "{} bytes for {given}", packed.len());
    }

    #[test]
    fn a_short_write_and_one_that_sets_nothing_are_kept_as_they_are() {
        let packed = pack("[]", &[], None);
        assert_eq!(packed.len(), HEAD + 12 + 4);
        let body = Body::read(&packed).expect("a body");
        assert_eq!((body.steps(), body.host()), ("[]", None));
        assert!(body.slots().expect("slots").is_empty());
        // A host that gave no text and one that gave an empty one differ.
        let empty = pack("[]", &[], Some(""));
        assert_eq!(Body::read(&empty).expect("a body").host(), Some(""));
    }

    #[test]
    fn the_last_step_on_a_slot_says_what_it_holds() {
        let slots = [
            Slot::new("e1", "todos/title").saying(Some("\"one\"".into())),
            Slot::new("e1", "todos/done").saying(Some("true".into())),
            Slot::new("e1", "todos/title"),
        ];
        let body = Body::read(&pack("[]", &slots, None)).expect("a body");
        assert_eq!(
            body.slots().expect("slots"),
            [Slot::new("e1", "todos/done").saying(Some("true".into())), Slot::new("e1", "todos/title")]
        );
    }

    #[test]
    fn a_damaged_body_is_never_read_in_part() {
        let (steps, slots, host) = a_line();
        let packed = pack(&steps, &slots, Some(&host));
        for cut in [0, 1, 4, 5, 40, packed.len() - 1] {
            assert!(Body::read(&packed[..cut]).is_err(), "cut at {cut}");
        }
        let mut other_kind = packed.clone();
        other_kind[0] = 7;
        assert!(Body::read(&other_kind).is_err());
        let mut other_length = packed;
        other_length[1] ^= 1;
        assert!(Body::read(&other_length).is_err());
        // Lengths inside that point past the end.
        let mut plain = pack("[]", &[], None);
        plain[HEAD] = 200;
        assert!(Body::read(&plain).is_err());
    }
}
