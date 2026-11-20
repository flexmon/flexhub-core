use fastembed::{TextEmbedding, InitOptions, EmbeddingModel};

fn main() {
    let mut model = TextEmbedding::try_new(InitOptions::new(EmbeddingModel::BGESmallENV15)).unwrap();
    let res = model.embed(vec!["Error exporting metrics to UAS: reading from stream failed: EOF"], None).unwrap();
    println!("{:?}", res[0]);
}
