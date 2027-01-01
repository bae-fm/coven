//! Which phones the computer that keeps a store agrees to (§20.2): each phone
//! gives its id here, and the relay asks about that id and lists the phones that
//! vouch. Once no device that gave an id is in the store, the computer withdraws
//! its agreement to it (`RelayAgreement`).

use super::computer::Switch;
use super::messages::{Challenge, PhoneId, ToRelay};
use super::{grown, RelayName};
use crate::computer::kept_json::{self, KeptJson};
use crate::computer::ComputerAccess;
use crate::StorageError;
use coven_crypto::ComputerKeys;
use coven_foundation::clock::ClockRef;
use coven_foundation::files::KeptStorage;
use coven_foundation::id_source::{DeviceId, IdSourceRef};
use coven_foundation::task::blocking_completing;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};

/// The file at the root of the store's storage folder with the phones' ids
/// (Appendix E.13).
const NAME: &str = ".coven-relay-phones";

/// More bytes than the devices of any store take.
const LONGEST: u64 = 16 * 1024 * 1024;

/// How long the relay's connection is up before the computer withdraws its
/// agreement to a phone whose device may not know yet that it is out. A phone
/// that is awake connects sooner, for its idle passes are five minutes apart
/// (§6.7). Its vouch may be what lets it.
const HEARS_ITS_STOP: Duration = Duration::from_secs(600);

/// How long after the computer began to try an answer to a phone waits for the
/// relay's first list. A relay that takes the computer's connection and says nothing
/// ends the try later, and the phone's exchange ends after 60 seconds with no byte
/// (§6.7).
const HEARS_THE_RELAY: Duration = Duration::from_secs(30);

/// The devices that gave each phone's id.
#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Phones {
    phones: BTreeMap<PhoneId, BTreeSet<DeviceId>>,
}

/// What the computer knows of the phones.
struct Known {
    /// As the file has them.
    phones: Phones,
    /// The devices that heard here that they are stopped.
    told: HashSet<DeviceId>,
    /// What was said since the app turned the relay's switch last.
    said: Said,
}

/// How far the computer's connection to the relay came.
enum Heard {
    /// The computer isn't connected there, and doesn't try to be.
    Away,
    /// The computer tries to connect, or is about to, and the relay's first list is
    /// yet to come. Answers to phones wait for it until the clock's `until`.
    Reaching { until: Duration },
    /// The phones that vouch, as the relay listed them last.
    Listed(HashSet<PhoneId>),
}

/// What the relay and the computer said of the phones on one connection.
struct Said {
    /// The turn of the switch that the connection belongs to.
    turn: u64,
    heard: Heard,
    /// The phones that the computer agreed to, with no withdrawal since and no list
    /// since that has the vouch.
    agreed: HashSet<PhoneId>,
}

impl Known {
    /// Whether the relay lists `phone`, where the computer can tell. A list without a
    /// phone that the computer agreed to can be from before the vouch
    /// (`RelayAgreement.standing_vouch_not_denied`).
    fn lists(&self, phone: &PhoneId) -> Option<bool> {
        let Heard::Listed(phones) = &self.said.heard else { return None };
        let listed = phones.contains(phone);
        (listed || !self.said.agreed.contains(phone)).then_some(listed)
    }

    /// The devices that gave `phone`, if any did. They are one phone's, whose
    /// hardware has the key: a phone that was reset gives its id as another device.
    fn gave(&self, phone: &PhoneId) -> Option<&BTreeSet<DeviceId>> {
        self.phones.phones.get(phone)
    }
}

/// What the relay says of a phone, or asks about it.
#[derive(Debug)]
pub(super) enum OfPhones {
    /// Each phone that vouches for the computer now.
    Vouch(HashSet<PhoneId>),
    Asked(PhoneId, Challenge),
    Ended(PhoneId),
    NotEnded(PhoneId),
}

/// How far the withdrawal of the agreement to a listed phone came on one
/// connection.
#[derive(Default)]
struct Withdrawal {
    /// When the computer first saw on this connection that no device of the
    /// phone is in the store.
    due: Option<Duration>,
    /// It went out, and the relay hasn't answered it.
    sent: bool,
    /// How many times the relay failed to end the agreement, and until when it
    /// is left alone after the last time.
    failures: u32,
    held: Duration,
}

/// The phones that the computer that keeps the store agrees to.
pub(crate) struct Agreements {
    folder: KeptStorage,
    ids: IdSourceRef,
    access: Arc<dyn ComputerAccess>,
    clock: ClockRef,
    /// Held over each write of the file, so that one is written after the other.
    saving: tokio::sync::Mutex<()>,
    known: watch::Sender<Known>,
}

impl Agreements {
    /// Read the ids that phones gave earlier. Where the file is damaged, the
    /// computer begins with none: each phone gives its id again as it connects.
    pub(crate) fn open(
        folder: KeptStorage,
        ids: IdSourceRef,
        access: Arc<dyn ComputerAccess>,
        clock: ClockRef,
    ) -> Result<Self, StorageError> {
        let phones = match kept_json::read(&folder, NAME, LONGEST)? {
            KeptJson::Read(phones) => phones,
            KeptJson::Missing => Phones::default(),
            KeptJson::Damaged(error) => {
                tracing::error!(%error, "the file of the phones that vouch is damaged, and coven starts a new one");
                Phones::default()
            }
        };
        let said = Said { turn: 0, heard: Heard::Away, agreed: HashSet::new() };
        let known = Known { phones, told: HashSet::new(), said };
        let saving = tokio::sync::Mutex::new(());
        Ok(Self { folder, ids, access, clock, saving, known: watch::channel(known).0 })
    }

    /// The app turned the relay's switch. With the relay on, the computer is about to
    /// connect there, which a phone that hears of the relay waits for. So the devices
    /// hear of a relay that is on after this. A connection of an earlier turn can still
    /// be closing, and what was said there counts no more.
    pub(crate) fn turned(&self, switch: Switch) {
        let heard = if switch.on { self.begun() } else { Heard::Away };
        let said = Said { turn: switch.turn, heard, agreed: HashSet::new() };
        self.known.send_modify(|known| known.said = said);
    }

    /// A try to connect that begins now.
    fn begun(&self) -> Heard {
        Heard::Reaching { until: self.clock.elapsed() + HEARS_THE_RELAY }
    }

    /// Change what was said, where the switch wasn't turned since its turn `turn`.
    fn change(&self, turn: u64, change: impl FnOnce(&mut Said)) {
        self.known.send_if_modified(|known| {
            let current = known.said.turn == turn;
            if current {
                change(&mut known.said);
            }
            current
        });
    }

    /// Run `connection`, which belongs to the turn `turn` of the switch: one try to
    /// connect to the relay, and the connection that it leads to.
    pub(super) async fn reaching<T>(&self, turn: u64, connection: impl Future<Output = T>) -> T {
        self.change(turn, |said| {
            if matches!(said.heard, Heard::Away) {
                said.heard = self.begun();
            }
        });
        let _reached = Reached { agreements: self, turn };
        connection.await
    }

    /// Whether the relay lists `phone`, or none where the computer can't tell: it
    /// isn't connected there, or it agreed to the phone and no list since has the
    /// vouch. A phone that gave its id asks the relay after this answer, and the relay
    /// then asks the computer. So while the computer tries to connect there, the
    /// answer waits for the relay's first list, until [`HEARS_THE_RELAY`] after the
    /// try began.
    pub(crate) async fn listed(&self, phone: &PhoneId) -> Option<bool> {
        self.tried().await;
        self.known.borrow().lists(phone)
    }

    /// Wait while the computer tries to connect to the relay, until
    /// [`HEARS_THE_RELAY`] after the try began.
    async fn tried(&self) {
        let mut known = self.known.subscribe();
        let Heard::Reaching { until } = known.borrow().said.heard else { return };
        let over = known.wait_for(|known| !matches!(known.said.heard, Heard::Reaching { .. }));
        tokio::select! {
            biased;
            known = over => drop(known.expect("the agreements have the sender")),
            () = self.clock.deadline(until.saturating_sub(self.clock.elapsed())) => {}
        }
    }

    /// Keep `phone` as the id that `device`, which is in the store, gave.
    pub(crate) async fn keep(&self, device: DeviceId, phone: PhoneId) -> Result<(), StorageError> {
        let _saving = self.saving.lock().await;
        let changed = {
            let known = self.known.borrow();
            let gave = known.gave(&phone).is_some_and(|devices| devices.contains(&device));
            (!gave).then(|| {
                let mut phones = known.phones.clone();
                // An id stays until its withdrawal is over.
                phones.phones.retain(|phone, _| {
                    known.lists(phone) != Some(false) || self.is_in(&known, phone)
                });
                phones.phones.entry(phone).or_default().insert(device);
                phones
            })
        };
        if let Some(phones) = changed {
            let (folder, staged) = (self.folder.clone(), self.ids.new_id().to_string());
            let (bugs, written) = (folder.bugs().clone(), phones.clone());
            blocking_completing("save the id of a phone", bugs, move || {
                kept_json::write(&folder, &staged, NAME, &written)
            })
            .await
            .unwrap_or_else(|failed| Err(failed.into()))?;
            self.known.send_modify(|known| known.phones = phones);
        }
        Ok(())
    }

    /// Each of `devices` heard here that it is stopped.
    pub(crate) fn told_stop(&self, devices: impl IntoIterator<Item = DeviceId>) {
        self.known.send_modify(|known| known.told.extend(devices));
    }

    /// Whether a device that gave `phone` is in the store.
    fn is_in(&self, known: &Known, phone: &PhoneId) -> bool {
        known.gave(phone).is_some_and(|gave| gave.iter().any(|device| self.access.is_in(*device)))
    }

    /// Answer what the relay called `relay` asks over one connection, which belongs
    /// to the turn `turn` of the switch, and withdraw the agreement to each listed
    /// phone that is out, until nothing more can arrive on `heard`.
    pub(super) async fn answer(
        &self,
        turn: u64,
        relay: &RelayName,
        keys: &ComputerKeys,
        mut heard: mpsc::UnboundedReceiver<OfPhones>,
        say: mpsc::UnboundedSender<ToRelay>,
    ) {
        let mut listed: BTreeMap<PhoneId, Withdrawal> = BTreeMap::new();
        let mut known = self.known.subscribe();
        loop {
            // Read before the devices are judged, so no change is missed.
            let changes = self.access.changes();
            let (next, withdrawn) = self.withdraw(&known.borrow_and_update(), &mut listed, &say);
            if !withdrawn.is_empty() {
                self.change(turn, |said| said.agreed.retain(|phone| !withdrawn.contains(phone)));
            }
            let due = async {
                match next {
                    Some(wait) => self.clock.deadline(wait).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                message = heard.recv() => match message {
                    None => return,
                    Some(OfPhones::Vouch(phones)) => {
                        listed.retain(|phone, _| phones.contains(phone));
                        for phone in &phones {
                            listed.entry(*phone).or_default();
                        }
                        self.change(turn, |said| {
                            // While a withdrawal is on its way, the vouch in the list
                            // can be the one that it ends.
                            said.agreed.retain(|phone| {
                                listed.get(phone).is_none_or(|withdrawal| withdrawal.sent)
                            });
                            said.heard = Heard::Listed(phones);
                        });
                    }
                    Some(OfPhones::Asked(phone, challenge)) => {
                        let agrees = self.is_in(&known.borrow(), &phone);
                        tell(&say, if agrees {
                            // Before the relay hears it, and the phone from the relay.
                            self.change(turn, |said| {
                                said.agreed.insert(phone);
                            });
                            let signature =
                                keys.relay_agreement(relay.as_str(), &challenge, &phone.0);
                            ToRelay::Agree(phone, challenge, *signature.as_bytes())
                        } else {
                            tracing::info!(%phone, "no device in the store gave the phone that wants to vouch");
                            ToRelay::Disagree(phone, challenge)
                        });
                    }
                    // The list without the phone came before.
                    Some(OfPhones::Ended(phone)) => {
                        tracing::info!(%phone, "the relay ended a phone's vouch");
                        listed.remove(&phone);
                    }
                    Some(OfPhones::NotEnded(phone)) => {
                        if let Some(withdrawal) = listed.get_mut(&phone) {
                            withdrawal.sent = false;
                            withdrawal.held = self.clock.elapsed() + grown(withdrawal.failures);
                            withdrawal.failures += 1;
                        }
                    }
                },
                () = self.access.changed(changes) => {}
                changed = known.changed() => changed.expect("the agreements have the sender"),
                () = due => {}
            }
        }
    }

    /// Withdraw the agreement to each listed phone for which that is due. Says how
    /// long the next one waits, and which were withdrawn.
    fn withdraw(
        &self,
        known: &Known,
        listed: &mut BTreeMap<PhoneId, Withdrawal>,
        say: &mpsc::UnboundedSender<ToRelay>,
    ) -> (Option<Duration>, Vec<PhoneId>) {
        let now = self.clock.elapsed();
        let (mut next, mut withdrawn) = (None, Vec::new());
        for (phone, withdrawal) in listed {
            if self.is_in(known, phone) {
                withdrawal.due = None;
                continue;
            }
            let due = *withdrawal.due.get_or_insert(now);
            if withdrawal.sent {
                continue;
            }
            let told = known
                .gave(phone)
                .is_some_and(|gave| gave.iter().all(|device| known.told.contains(device)));
            let hears = if told { Duration::ZERO } else { HEARS_ITS_STOP };
            let at = (due + hears).max(withdrawal.held);
            if at <= now {
                withdrawal.sent = true;
                tell(say, ToRelay::EndAgreement(*phone));
                withdrawn.push(*phone);
            } else {
                next = Some(next.map_or(at - now, |next: Duration| next.min(at - now)));
            }
        }
        (next, withdrawn)
    }
}

/// Say `message` to the relay. The connection that ends takes what it didn't say
/// with it.
fn tell(say: &mpsc::UnboundedSender<ToRelay>, message: ToRelay) {
    drop(say.send(message));
}

/// One try to connect to the relay, and the connection that it leads to. Once that is
/// over, what was said there says nothing more.
struct Reached<'a> {
    agreements: &'a Agreements,
    turn: u64,
}

impl Drop for Reached<'_> {
    fn drop(&mut self) {
        self.agreements.change(self.turn, |said| {
            said.heard = Heard::Away;
            said.agreed.clear();
        });
    }
}

#[cfg(test)]
#[path = "agreements_tests.rs"]
pub(super) mod tests;
