// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The fixed-size names of the protocol: an event's id, a key, a signature.
//! Held as bytes; their text is lowercase hex.

use std::fmt;

use crate::hex::{self, Hex};
use crate::{ID_HEX_LEN, SIG_HEX_LEN};

macro_rules! bytes_name {
    ($(#[$doc:meta])* $name:ident, $n:literal, $hex:expr) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(pub [u8; $n]);

        impl $name {
            /// From exactly the right number of lowercase hex digits.
            pub fn from_hex(text: &str) -> Option<Self> {
                hex::decode::<$n>(text.as_bytes()).map($name)
            }

            /// The bytes.
            pub fn as_bytes(&self) -> &[u8; $n] {
                &self.0
            }

            /// The lowercase hex, on the stack.
            pub fn hex(&self) -> Hex<{ $hex }> {
                Hex::of(&self.0)
            }

            /// The lowercase hex as a string.
            pub fn to_hex(&self) -> String {
                self.hex().as_str().to_string()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str(self.hex().as_str())
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.hex().as_str())
            }
        }
    };
}

bytes_name!(
    /// The id of an event: the sha256 of its NIP-01 serialization.
    EventId, 32, ID_HEX_LEN
);
bytes_name!(
    /// A public key, x-only (BIP-340).
    PubKey, 32, ID_HEX_LEN
);
bytes_name!(
    /// A Schnorr signature (BIP-340).
    Sig, 64, SIG_HEX_LEN
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_go_to_hex_and_back() {
        let text = "0f".repeat(32);
        let id = EventId::from_hex(&text).unwrap();
        assert_eq!(id.0, [0x0f; 32]);
        assert_eq!(id.to_hex(), text);
        assert_eq!(format!("{id}"), text);
        assert!(EventId::from_hex(&text.to_uppercase()).is_none());
        assert!(PubKey::from_hex(&"AB".repeat(32)).is_none(), "capitals are not taken");
        assert!(PubKey::from_hex(&"ab".repeat(31)).is_none());
        let sig = Sig::from_hex(&"cd".repeat(64)).unwrap();
        assert_eq!(&*sig.hex(), "cd".repeat(64));
        assert!(EventId([1; 32]) < EventId([2; 32]), "ids order as their bytes, so as their hex");
    }
}
