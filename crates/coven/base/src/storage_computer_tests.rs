use super::*;
use crate::test_support::StoreFixture;
use coven_foundation::clock::within;
use coven_foundation::network_watch::{NetworkSource, NetworkWatch, TestNetwork};
use coven_storage::{ComputerAddress, ComputerFinder, FoundAddresses};
use tokio::sync::{mpsc, watch};

/// The app's finder: the search that runs, whose finds a test sends, and none
/// while the app doesn't look.
struct Finder(watch::Sender<Option<mpsc::UnboundedSender<ComputerAddress>>>);

impl ComputerFinder for Finder {
    fn look(&self, _computer: ComputerKey) -> FoundAddresses {
        let (found, finds) = mpsc::unbounded_channel();
        self.0.send_replace(Some(found));
        Box::pin(futures_util::stream::unfold(finds, |mut finds| async {
            finds.recv().await.map(|address| (address, finds))
        }))
    }
}

impl Finder {
    /// The search that the app runs.
    async fn search(&self) -> mpsc::UnboundedSender<ComputerAddress> {
        let mut searches = self.0.subscribe();
        let search = within(searches.wait_for(Option::is_some)).await.expect("the app looks");
        let search = search.unwrap().clone();
        search.expect("a search runs")
    }

    /// Wait until the app has let the search that runs go.
    async fn lets_go(&self) {
        let search = self.search().await;
        within(search.closed()).await.expect("the app's search ends");
        self.0.send_replace(None);
    }
}

/// A store that another computer keeps, which nothing has connected to.
struct Kept {
    store: StoreFixture,
    finder: Arc<Finder>,
    computer: AnotherComputer,
    _network: NetworkWatch,
}

impl Kept {
    async fn new() -> Self {
        let store = StoreFixture::new().await;
        let source = NetworkSource::Test(TestNetwork::new(true, false));
        let bugs = store.database.bugs().clone();
        let network = NetworkWatch::start(&source, &bugs).unwrap();
        let finder = Arc::new(Finder(watch::channel(None).0));
        let reach = ComputerReach::of_store(
            Some(finder.clone()),
            None,
            None,
            store.waits.network_reports(),
            network.view(),
            store.recorder.clone(),
            bugs,
        );
        let key = coven_crypto::ComputerKeys::generate().unwrap().public();
        let (waits, database) = (store.waits.clone(), store.database.clone());
        let computer = AnotherComputer::follow(key, reach, waits, database);
        Self { store, finder, computer, _network: network }
    }

    async fn close(self) {
        self.computer.close().await;
        self.store.close().await;
    }
}

/// The store shows that no connection is open from the moment it opens, so an
/// app never reads the route as the keeping computer's own.
#[tokio::test]
async fn the_route_is_known_once_the_store_is_open() {
    let kept = Kept::new().await;
    let route: Option<String> = kept
        .store
        .database
        .read(|sql| {
            let sql = sql.query_row("SELECT route FROM coven_sync_status", [], |row| row.get(0))?;
            Ok::<_, coven_database::DbError>(sql)
        })
        .await
        .unwrap();
    assert_eq!(route.as_deref(), Some("none"));
    kept.close().await;
}

/// The app looks for the computer from the start of sync to its stop, and
/// again once sync starts again.
#[tokio::test]
async fn the_app_looks_while_sync_is_started() {
    let kept = Kept::new().await;
    assert!(kept.finder.0.borrow().is_none());
    for _ in 0..2 {
        kept.store.waits.sync_started().await.unwrap();
        drop(kept.finder.search().await);
        kept.store.waits.sync_stopped().await.unwrap();
        kept.finder.lets_go().await;
    }
    kept.close().await;
}

/// The search is gone once the store's part that follows the computer closes.
#[tokio::test]
async fn closing_lets_the_search_go() {
    let kept = Kept::new().await;
    kept.store.waits.sync_started().await.unwrap();
    let search = kept.finder.search().await;
    kept.computer.close().await;
    assert!(search.is_closed());
    kept.store.close().await;
}

/// An app can drop the store without closing it.
#[tokio::test]
async fn dropping_lets_the_search_go() {
    let kept = Kept::new().await;
    kept.store.waits.sync_started().await.unwrap();
    let search = kept.finder.search().await;
    drop(kept.computer);
    within(search.closed()).await.expect("the app's search ends");
    kept.store.close().await;
}

/// Each address found is a report that the computer is there.
#[tokio::test]
async fn a_found_address_reports_the_computer() {
    let kept = Kept::new().await;
    kept.store.waits.sync_started().await.unwrap();
    let mut finds = kept.store.waits.finds();
    let search = kept.finder.search().await;
    search.send("192.168.1.30:4710".parse().unwrap()).unwrap();
    within(finds.changed()).await.expect("the find is reported").unwrap();
    kept.close().await;
}

/// A join's first load runs before sync starts. The app looks for the computer
/// until the load ends, and no longer.
#[tokio::test]
async fn the_app_looks_during_a_joins_first_load() {
    let kept = Kept::new().await;
    let search = kept.computer.during_join(kept.finder.search()).await;
    assert!(search.is_closed());
    kept.close().await;
}
