//! The calls an app makes on its store that a test makes without the app.

use crate::StoreDatabase;
use coven_database_base::DbError;

#[doc(hidden)]
impl StoreDatabase {
    /// Dismiss lost values in a write of their own, as the app's
    /// `dismiss_lost_values` does.
    pub async fn dismiss_lost_values(
        &self,
        values: &[coven_database_base::LostValue],
    ) -> Result<(), DbError> {
        let values = values.to_vec();
        self.staged_write::<_, _, _, _, coven_database_base::DbError>(
            |_| Ok(()),
            move |sql, ()| sql.dismiss_lost_values(&values),
        )
        .await
    }
}
