//! Column transform stage — string ops (lowercase, strip_colons, ff3_encrypt, etc).

use anyhow::Result;
use async_trait::async_trait;
use std::sync::{Arc, OnceLock};

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::transform::column_transforms::{self, CompiledTransform};
use crate::transform::ff3_cipher::Ff3Cipher;
use crate::config::pipeline::ColumnTransform;

/// Pre-compiled column transform stage.
///
/// Applies string operations (lowercase, uppercase, strip_colons,
/// starts_with, contains, split_index, ff3_encrypt) to columns.
pub struct ColumnTransformStage {
    pub config: Vec<ColumnTransform>,
    /// Optional FF3-1 cipher, pre-resolved at pipeline startup from GCP Secret Manager.
    pub cipher: Option<Arc<Ff3Cipher>>,
    pub compiled: OnceLock<Vec<CompiledTransform>>,
}

#[async_trait]
impl Stage for ColumnTransformStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let cipher = self.cipher.clone();
        let compiled = self.compiled.get_or_init(|| {
            column_transforms::compile_transforms(
                &self.config,
                &input.batch.schema(),
                cipher.as_ref(),
            )
        });

        let output = column_transforms::apply_column_transforms(&input.batch, compiled);
        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "column_transform" }
}
