//! The address list of a computer that keeps a store (§20.2, format.md D13):
//! its name and its addresses, with a number that rises with each change.

use super::ComputerAddress;
use crate::config::check_computer_name;
use crate::{StorageError, StorageFailure};
use coven_format::code_fields::{FieldReader, FieldWriter};
use coven_format::Error as FieldError;

/// The most local addresses that a list has.
pub(super) const MOST_LOCAL: usize = 16;

/// The most bytes that a code which a person sees gives the addresses.
const CODE_ADDRESSES: usize = 320;

/// The name and the addresses of a computer that keeps a store, as it tells
/// them to devices and as codes carry them (§20.2).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "ListFields", into = "ListFields")]
pub struct AddressList {
    number: u64,
    full: bool,
    name: String,
    external: Option<ComputerAddress>,
    local: Vec<ComputerAddress>,
}

/// A list as JSON has it, before it is checked.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ListFields {
    number: u64,
    full: bool,
    name: String,
    external: Option<ComputerAddress>,
    local: Vec<ComputerAddress>,
}

/// Where an address of the computer leads from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AddressKind {
    /// The computer's own network.
    Local,
    /// Any network.
    External,
}

/// Fields that make no address list.
#[derive(Debug, thiserror::Error)]
pub(super) enum InvalidList {
    #[error("the list has no address of the computer")]
    NoAddress,
    #[error("the list has more than {MOST_LOCAL} local addresses")]
    TooMany,
    #[error("the computer's name is empty or invalid")]
    Name(#[source] StorageError),
    #[error(
        "the address {0} names a network interface of one device, so other devices can't use it"
    )]
    OneDevice(ComputerAddress),
}

impl TryFrom<ListFields> for AddressList {
    type Error = InvalidList;

    fn try_from(fields: ListFields) -> Result<Self, InvalidList> {
        let ListFields { number, full, name, external, local } = fields;
        if external.is_none() && local.is_empty() {
            return Err(InvalidList::NoAddress);
        }
        if local.len() > MOST_LOCAL {
            return Err(InvalidList::TooMany);
        }
        check_computer_name(&name).map_err(InvalidList::Name)?;
        if let Some(address) = external.iter().chain(&local).find(|address| !address.is_shareable())
        {
            return Err(InvalidList::OneDevice(address.clone()));
        }
        Ok(Self { number, full, name, external, local })
    }
}

impl From<AddressList> for ListFields {
    fn from(list: AddressList) -> Self {
        let AddressList { number, full, name, external, local } = list;
        Self { number, full, name, external, local }
    }
}

impl AddressList {
    /// The full list of a computer called `name`.
    pub(super) fn of_computer(
        number: u64,
        name: String,
        external: Option<ComputerAddress>,
        local: Vec<ComputerAddress>,
    ) -> Result<Self, InvalidList> {
        ListFields { number, full: true, name, external, local }.try_into()
    }

    /// The full list with `number` of a computer called "Ana's Mac", with these
    /// addresses, for the tests of another crate.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn for_test(number: u64, external: Option<&str>, local: &[&str]) -> Self {
        let address = |text: &str| text.parse().expect("a test gives an address");
        let (external, local) = (external.map(address), local.iter().copied().map(address));
        Self::of_computer(number, "Ana's Mac".into(), external, local.collect())
            .expect("a test gives a list")
    }

    /// This list of a computer called `name`, for the tests of another crate.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn named(self, name: String) -> Self {
        Self { name, ..self }
    }

    /// Rises with each change of the name or the addresses on the computer.
    pub fn number(&self) -> u64 {
        self.number
    }

    /// What the person calls the computer.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The address that leads to the computer from other networks.
    pub fn external(&self) -> Option<&ComputerAddress> {
        self.external.as_ref()
    }

    /// The addresses that lead to the computer on its own network, in the
    /// app's order.
    pub fn local(&self) -> &[ComputerAddress] {
        &self.local
    }

    /// Whether the list has each address that the computer had under this
    /// number.
    pub fn is_full(&self) -> bool {
        self.full
    }

    /// Whether this list, just heard, takes the place of `known`: it is a
    /// later one, or the full one of a number whose list `known` has in part
    /// (`SavedName.replaces`). Two connections can deliver lists out of order.
    pub fn replaces(&self, known: &Self) -> bool {
        self.number > known.number || (self.number == known.number && self.full && !known.full)
    }

    /// Whether a device that has `known` ends with this list on hearing it:
    /// it has this one already, or this one replaces it.
    pub(super) fn is_heard_over(&self, known: &Self) -> bool {
        self == known || self.replaces(known)
    }

    /// Whether both lists say the same of the computer, whatever their
    /// numbers.
    pub(super) fn says_what(&self, other: &Self) -> bool {
        (&self.name, &self.external, &self.local) == (&other.name, &other.external, &other.local)
    }

    /// This list with the number after this one's, for a change of it.
    pub(super) fn numbered(self, number: u64) -> Self {
        Self { number, ..self }
    }

    /// Each address with its kind, the local ones first.
    pub(super) fn addresses(&self) -> impl Iterator<Item = (AddressKind, &ComputerAddress)> {
        let local = self.local.iter().map(|address| (AddressKind::Local, address));
        local.chain(self.external.iter().map(|address| (AddressKind::External, address)))
    }

    /// The list for a code that a person sees, as a QR code is: the name, the
    /// external address, and the first local ones that fit. The external one leads to the computer from anywhere, and a device
    /// on the computer's own network can find it there.
    pub(crate) fn for_code(&self) -> Self {
        let mut room = CODE_ADDRESSES;
        let mut fits = |address: &ComputerAddress| {
            let fits = address.packed_len() <= room;
            room = room.saturating_sub(address.packed_len());
            fits
        };
        let external = self.external.clone().filter(&mut fits);
        let local: Vec<_> =
            self.local.iter().take_while(|address| fits(address)).cloned().collect();
        let whole = external == self.external && local.len() == self.local.len();
        let (number, name) = (self.number, self.name.clone());
        Self { number, full: self.full && whole, name, external, local }
    }

    pub(crate) fn pack(&self, out: &mut FieldWriter) -> Result<(), FieldError> {
        out.bytes(&self.number.to_be_bytes())?;
        out.u8(self.full.into())?;
        out.text(&self.name)?;
        out.option(self.external(), |out, address| address.pack(out))?;
        // `MOST_LOCAL` bounds them.
        out.u8(self.local.len() as u8)?;
        self.local.iter().try_for_each(|address| address.pack(out))
    }

    pub(crate) fn unpack(input: &mut FieldReader<'_>) -> Result<Self, StorageError> {
        let number = u64::from_be_bytes(input.bytes()?);
        let full = match input.u8()? {
            0 => false,
            1 => true,
            tag => return Err(FieldError::UnknownTag { field: "full address list", tag }.into()),
        };
        let fields = ListFields {
            number,
            full,
            name: input.text("computer's name")?,
            external: input.option(ComputerAddress::unpack)?,
            local: (0..input.u8()?)
                .map(|_| ComputerAddress::unpack(input))
                .collect::<Result<_, _>>()?,
        };
        fields.try_into().map_err(|error: InvalidList| StorageFailure::Encoding.with_source(error))
    }
}

#[cfg(test)]
#[path = "address_list_tests.rs"]
mod tests;
