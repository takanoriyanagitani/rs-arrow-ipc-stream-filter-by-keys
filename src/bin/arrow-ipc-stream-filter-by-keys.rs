use std::collections::BTreeSet;
use std::fs::File;
use std::io::{self, BufRead};
use std::path::PathBuf;

use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;

use clap::Parser;

use datafusion::prelude::SessionContext;

use futures::TryStreamExt;

use rs_arrow_ipc_stream_filter_by_keys::{ColumnName, Keys, Plan};

#[derive(Parser)]
struct Opts {
    #[clap(long)]
    key_name: String,
    #[clap(long)]
    keys_plain_text: PathBuf,
}

#[tokio::main]
async fn main() -> Result<(), io::Error> {
    let opts = Opts::parse();

    let keys = {
        let f = File::open(opts.keys_plain_text)?;
        let r = io::BufReader::new(f);
        let s = r.lines().collect::<Result<BTreeSet<_>, _>>()?;
        Keys(s)
    };

    let reader = StreamReader::try_new(io::stdin().lock(), None).map_err(io::Error::other)?;

    let schema = reader.schema();

    let ctx = SessionContext::new();

    let batches = reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)?;
    let df = ctx.read_batches(batches)?;

    let plan = Plan(df).into_filtered(keys.into_filter_expr(ColumnName(opts.key_name), false))?;

    let mut stream = plan.into_stream().await?;

    let mut writer =
        StreamWriter::try_new(io::stdout().lock(), &schema).map_err(io::Error::other)?;

    while let Some(batch) = stream.try_next().await.map_err(io::Error::other)? {
        writer.write(&batch).map_err(io::Error::other)?;
    }

    Ok(())
}
