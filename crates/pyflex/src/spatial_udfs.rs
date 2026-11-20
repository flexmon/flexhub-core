//! Spatial UDF registration for DataFusion SessionContext.
//!
//! Provides the same spatial/geo functions available in FlexQL (JavaScript),
//! but implemented as DataFusion scalar UDFs for Python SQL queries.
//!
//! Functions:
//! - st_distance_m(lat1, lon1, lat2, lon2) → Float64 (meters, Haversine)
//! - st_point_in_bbox(lat, lon, min_lat, min_lon, max_lat, max_lon) → Boolean

use arrow::array::*;
use arrow::datatypes::DataType;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use std::sync::Arc;

// ═══════════════════════════════════════════════════════════
//  Helpers: broadcast ColumnarValue args to equal-length arrays
// ═══════════════════════════════════════════════════════════

/// Convert a slice of ColumnarValues into Float64Arrays, broadcasting scalars to match
/// the longest array length. This is critical for SQL like:
///   st_distance_m(latitude, longitude, 51.47, -0.45)
/// where latitude/longitude are arrays and 51.47/-0.45 are scalar constants.
fn broadcast_to_f64_arrays(args: &[ColumnarValue]) -> datafusion::error::Result<Vec<Float64Array>> {
    // Find the batch length from any Array arg
    let batch_len = args.iter().find_map(|a| match a {
        ColumnarValue::Array(arr) => Some(arr.len()),
        _ => None,
    }).unwrap_or(1);

    args.iter().map(|arg| {
        match arg {
            ColumnarValue::Array(arr) => {
                // Cast to Float64 if needed (handles Float32 columns)
                let f64_arr = arrow::compute::cast(arr, &DataType::Float64)
                    .map_err(|e| datafusion::error::DataFusionError::Execution(
                        format!("Cannot cast to Float64: {}", e),
                    ))?;
                f64_arr.as_any()
                    .downcast_ref::<Float64Array>()
                    .cloned()
                    .ok_or_else(|| datafusion::error::DataFusionError::Execution(
                        "Cast to Float64 failed".to_string(),
                    ))
            }
            ColumnarValue::Scalar(scalar) => {
                // Broadcast scalar to full batch length
                use datafusion::common::ScalarValue;
                let val: Option<f64> = match scalar {
                    ScalarValue::Float64(v) => *v,
                    ScalarValue::Float32(v) => v.map(|x| x as f64),
                    ScalarValue::Int32(v) => v.map(|x| x as f64),
                    ScalarValue::Int64(v) => v.map(|x| x as f64),
                    other => return Err(datafusion::error::DataFusionError::Execution(
                        format!("Cannot coerce {:?} to Float64", other),
                    )),
                };
                match val {
                    Some(v) => Ok(Float64Array::from(vec![v; batch_len])),
                    None => Ok(Float64Array::new_null(batch_len)),
                }
            }
        }
    }).collect()
}

// ═══════════════════════════════════════════════════════════
//  st_distance_m(lat1, lon1, lat2, lon2) → meters (Haversine)
// ═══════════════════════════════════════════════════════════

#[derive(Debug)]
struct StDistanceM;

impl ScalarUDFImpl for StDistanceM {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "st_distance_m" }

    fn signature(&self) -> &Signature {
        static SIG: std::sync::OnceLock<Signature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| Signature::any(4, Volatility::Immutable))
    }

    fn return_type(&self, _args: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::error::Result<ColumnarValue> {
        let arrays = broadcast_to_f64_arrays(&args.args)?;
        let (lat1, lon1, lat2, lon2) = (&arrays[0], &arrays[1], &arrays[2], &arrays[3]);

        let result: Float64Array = (0..lat1.len())
            .map(|i| {
                if lat1.is_null(i) || lon1.is_null(i) || lat2.is_null(i) || lon2.is_null(i) {
                    None
                } else {
                    Some(haversine_m(lat1.value(i), lon1.value(i), lat2.value(i), lon2.value(i)))
                }
            })
            .collect();

        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

fn haversine_m(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    const R: f64 = 6_371_000.0;
    let d_lat = (lat2 - lat1).to_radians();
    let d_lon = (lon2 - lon1).to_radians();
    let a = (d_lat / 2.0).sin().powi(2)
        + lat1.to_radians().cos() * lat2.to_radians().cos() * (d_lon / 2.0).sin().powi(2);
    R * 2.0 * a.sqrt().atan2((1.0 - a).sqrt())
}

// ═══════════════════════════════════════════════════════════
//  st_point_in_bbox(lat, lon, min_lat, min_lon, max_lat, max_lon) → Boolean
// ═══════════════════════════════════════════════════════════

#[derive(Debug)]
struct StPointInBbox;

impl ScalarUDFImpl for StPointInBbox {
    fn as_any(&self) -> &dyn std::any::Any { self }
    fn name(&self) -> &str { "st_point_in_bbox" }

    fn signature(&self) -> &Signature {
        static SIG: std::sync::OnceLock<Signature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| Signature::any(6, Volatility::Immutable))
    }

    fn return_type(&self, _args: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> datafusion::error::Result<ColumnarValue> {
        let arrays = broadcast_to_f64_arrays(&args.args)?;
        let (lat, lon) = (&arrays[0], &arrays[1]);
        let (min_lat, min_lon) = (&arrays[2], &arrays[3]);
        let (max_lat, max_lon) = (&arrays[4], &arrays[5]);

        let result: BooleanArray = (0..lat.len())
            .map(|i| {
                if lat.is_null(i) || lon.is_null(i) {
                    Some(false)
                } else {
                    let la = lat.value(i);
                    let lo = lon.value(i);
                    Some(
                        la >= min_lat.value(i) && la <= max_lat.value(i)
                            && lo >= min_lon.value(i) && lo <= max_lon.value(i),
                    )
                }
            })
            .collect();

        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

// ═══════════════════════════════════════════════════════════
//  Registration
// ═══════════════════════════════════════════════════════════

/// Register all spatial/geo UDFs on a DataFusion SessionContext.
pub fn register_spatial_udfs(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(StDistanceM));
    ctx.register_udf(ScalarUDF::from(StPointInBbox));
}
