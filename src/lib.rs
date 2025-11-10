use std::collections::BTreeSet;
use std::io;

use datafusion::dataframe::DataFrame;

use datafusion::logical_expr::Expr;

use datafusion::physical_plan::SendableRecordBatchStream;

use datafusion::prelude::col;
use datafusion::prelude::lit;

pub struct Plan(pub DataFrame);

impl Plan {
    pub async fn into_stream(self) -> Result<SendableRecordBatchStream, io::Error> {
        self.0.execute_stream().await.map_err(io::Error::other)
    }
}

impl Plan {
    pub fn into_filtered(self, filter: Expr) -> Result<Self, io::Error> {
        self.0.filter(filter).map_err(io::Error::other).map(Self)
    }
}

pub struct ColumnName(pub String);

impl ColumnName {
    pub fn into_expr(self) -> Expr {
        col(self.0)
    }

    pub fn into_filter_by_keys(self, keys: Vec<Expr>, negate: bool) -> Expr {
        self.into_expr().in_list(keys, negate)
    }
}

pub struct Keys<K>(pub BTreeSet<K>);

impl<K> Keys<K> {
    pub fn into_keys(self) -> impl Iterator<Item = K> {
        self.0.into_iter()
    }
}

impl<K> Keys<K>
where
    K: datafusion::logical_expr::Literal,
{
    pub fn key2expr(key: K) -> Expr {
        lit(key)
    }

    pub fn into_expr_keys(self) -> Vec<Expr> {
        self.into_keys().map(Self::key2expr).collect()
    }

    pub fn into_filter_expr(self, col: ColumnName, negate: bool) -> Expr {
        col.into_filter_by_keys(self.into_expr_keys(), negate)
    }
}
