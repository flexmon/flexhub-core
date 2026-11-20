pub mod vector_udfs;

use datafusion::prelude::SessionContext;
use datafusion::logical_expr::ScalarUDF;

pub fn register_math_udfs(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(vector_udfs::SimilarityUDF::new()));
    ctx.register_udf(ScalarUDF::from(vector_udfs::ArraySumUDF::new()));
    tracing::info!("Registered math UDFs");
}
