use std::cell::RefCell;
use std::rc::Rc;

use jsonrpc_v2::{Data, Error, Params, Server};
use serde::Deserialize;
use serde::Serialize;
use once_cell::sync::Lazy;
use std::sync::Arc;
use zkwasm_host_circuits::host::datahash::DataHashRecord;
use zkwasm_host_circuits::host::datahash::MongoDataHash;
use zkwasm_host_circuits::host::db::RocksDB;
use zkwasm_host_circuits::host::db::TreeDB;
use zkwasm_host_circuits::host::merkle::MerkleTree;
use zkwasm_host_circuits::host::mongomerkle::MongoMerkle;
use zkwasm_host_circuits::host::mongomerkle::MerkleRecord;
use zkwasm_host_circuits::proof::MERKLE_DEPTH;

use std::time::Instant;
use std::sync::Mutex;

//use tokio::runtime::Runtime;

static DB: Lazy<Arc<Mutex<RocksDB>>> = Lazy::new(|| {
    Arc::new(Mutex::new(RocksDB::new(std::env::var("DB_URI").unwrap()).unwrap()))
});


// Helper function to convert Arc<Mutex<RocksDB>> to Rc<RefCell<dyn TreeDB>>
fn arc_to_rc_refcell(db: Arc<Mutex<RocksDB>>) -> Rc<RefCell<dyn TreeDB>> {
    struct Wrapper {
        inner: Arc<Mutex<RocksDB>>,
    }
    
    impl TreeDB for Wrapper {
        fn get_merkle_record(&self, hash: &[u8; 32]) -> Result<Option<MerkleRecord>, anyhow::Error> {
            self.inner.lock().unwrap().get_merkle_record(hash)
        }

        fn set_merkle_record(&mut self, record: MerkleRecord) -> Result<(), anyhow::Error> {
            self.inner.lock().unwrap().set_merkle_record(record)
        }

        fn set_merkle_records(&mut self, records: &Vec<MerkleRecord>) -> Result<(), anyhow::Error> {
            self.inner.lock().unwrap().set_merkle_records(records)
        }

        fn get_data_record(&self, hash: &[u8; 32]) -> Result<Option<DataHashRecord>, anyhow::Error> {
            self.inner.lock().unwrap().get_data_record(hash)
        }

        fn set_data_record(&mut self, record: DataHashRecord) -> Result<(), anyhow::Error> {
            self.inner.lock().unwrap().set_data_record(record)
        }

        fn start_record(&mut self, db: RocksDB) -> Result<(), anyhow::Error> {
            self.inner.lock().unwrap().start_record(db)
        }

        fn stop_record(&mut self) -> Result<RocksDB, anyhow::Error> {
            self.inner.lock().unwrap().stop_record()
        }

        fn is_recording(&self) -> bool {
            self.inner.lock().unwrap().is_recording()
        }
    }
    
    Rc::new(RefCell::new(Wrapper { inner: db }))
}

#[derive(Clone, Deserialize, Serialize)]
pub struct UpdateLeafRequest {
    root: [u8; 32],
    data: [u8; 32],
    index: String, // u64 encoding
}
#[derive(Deserialize)]
pub struct UpdateLeavesRequest {
    root: [u8; 32],
    updates: Vec<(String, [u8; 32])>,
}
#[derive(Clone, Deserialize, Serialize)]
pub struct GetLeafRequest {
    root: [u8; 32],
    index: String,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct UpdateRecordRequest {
    hash: [u8; 32],
    data: Vec<String>, // vec u64 string
}
#[derive(Clone, Deserialize, Serialize)]
pub struct GetRecordRequest {
    hash: [u8; 32],
}

fn get_mt(root: [u8; 32]) -> MongoMerkle<32> {
    MongoMerkle::<MERKLE_DEPTH>::construct([0; 32], root, Some(arc_to_rc_refcell(DB.clone())))
}

async fn update_leaf(Params(request): Params<UpdateLeafRequest>) -> Result<[u8; 32], Error> {
    let start = Instant::now();
    let index = u64::from_str_radix(request.index.as_str(), 10).unwrap();
    let hash = actix_web::web::block(move || {
        let mut mt = get_mt(request.root);
        mt.update_leaf_data_with_proof(index, &request.data.to_vec())
            .map_err(|e| {
                println!("update leaf data with proof error {:?}", e);
                Error::INTERNAL_ERROR
            })?;
        Ok(mt.get_root_hash())
    })
    .await
    .map_err(|_| Error::INTERNAL_ERROR)?;
    let duration = start.elapsed();
    println!("time taken for update_leaf is {:?}", duration);
    hash
}

async fn update_leaves(Params(request): Params<UpdateLeavesRequest>) -> Result<[u8; 32], Error> {
    actix_web::web::block(move || {
        let mut mt = get_mt(request.root);
        for (idx_str, data) in request.updates {
            let idx = u64::from_str_radix(&idx_str, 10).unwrap();
            mt.update_leaf_data_with_proof(idx, &data.to_vec()).map_err(|_| Error::INTERNAL_ERROR)?;
        }
        Ok(mt.get_root_hash())
    }).await.map_err(|_| Error::INTERNAL_ERROR)?
}

async fn get_leaf(Params(request): Params<GetLeafRequest>) -> Result<[u8; 32], Error> {
    let start = Instant::now();
    let index = u64::from_str_radix(request.index.as_str(), 10).unwrap();
    let leaf = actix_web::web::block(move || {
        let mt = get_mt(request.root);
        let (leaf, _) = mt.get_leaf_with_proof(index).map_err(|e| {
            println!("get leaf error {:?}", e);
            Error::INTERNAL_ERROR
        })?;
        Ok(leaf)
    })
    .await
    .map_err(|_| Error::INTERNAL_ERROR)?;
    let duration = start.elapsed();
    println!("time taken for get_leaf is {:?}", duration);
    leaf.map(|l| {
        l.data.unwrap_or([0; 32])
    })
}
async fn update_record(Params(request): Params<UpdateRecordRequest>) -> Result<(), Error> {
    let _ = actix_web::web::block(move || {
        let mut mongo_datahash = MongoDataHash::construct([0; 32], Some(arc_to_rc_refcell(DB.clone())));
        mongo_datahash.update_record({
            DataHashRecord {
                hash: request.hash,
                data: request
                    .data
                    .iter()
                    .map(|x| {
                        let x = u64::from_str_radix(x, 10).unwrap();
                        x.to_le_bytes()
                    })
                    .flatten()
                    .collect::<Vec<u8>>(),
            }
        })
    })
    .await
    .map_err(|_| Error::INTERNAL_ERROR)?;
    Ok(())
}

async fn get_record(Params(request): Params<GetRecordRequest>) -> Result<Vec<String>, Error> {
    let datahashrecord = actix_web::web::block(move || {
        let mongo_datahash = MongoDataHash::construct([0; 32], Some(arc_to_rc_refcell(DB.clone())));
        mongo_datahash.get_record(&request.hash).unwrap()
    })
    .await
    .map_err(|_| Error::INTERNAL_ERROR)?;
    let data = datahashrecord.map_or(vec![], |r| {
        r.data
            .chunks_exact(8)
            .into_iter()
            .into_iter()
            .map(|x| u64::from_le_bytes(x.try_into().unwrap()).to_string())
            .collect::<Vec<String>>()
    });
    Ok(data)
}

use clap::Parser;

#[derive(Parser, Debug)]
#[clap(version = "1.0", author = "Sinka")]
struct Args {
    /// The URI to be processed
    #[clap(short, long)]
    uri: String,
}

fn main() -> std::io::Result<()> {
    let args = Args::parse();
    std::env::set_var("DB_URI", args.uri);
    let rpc = Server::new()
        .with_data(Data::new(String::from("Hello!")))
        .with_method("update_leaf", update_leaf)
        .with_method("update_leaves", update_leaves)
        .with_method("get_leaf", get_leaf)
        .with_method("update_record", update_record)
        .with_method("get_record", get_record)
        .finish();

    actix_web::rt::System::new().block_on(
        actix_web::HttpServer::new(move || {
            let rpc = rpc.clone();
            actix_web::App::new().service(
                actix_web::web::service("/")
                    .guard(actix_web::guard::Post())
                    .finish(rpc.into_web_service()),
            )
        })
        .bind("0.0.0.0:3030")?
        .run(),
    )
}

#[test]
fn update_leaf_test() {
    let request = UpdateLeafRequest {
        root: [
            209, 25, 6, 57, 202, 38, 63, 205, 230, 191, 218, 42, 142, 209, 137, 151, 3, 59, 129,
            218, 89, 249, 19, 143, 222, 94, 61, 88, 8, 55, 104, 39,
        ],
        data: [
            46, 49, 43, 246, 232, 24, 211, 241, 73, 195, 156, 126, 82, 150, 152, 41, 162, 86, 181,
            181, 123, 175, 165, 155, 192, 168, 58, 5, 211, 77, 237, 5,
        ],
        index: "4294967296".to_string(),
    };
    println!(
        "update leaf {:?} {:?} {:?}",
        request.root, request.data, request.index
    );
    let index = u64::from_str_radix(request.index.as_str(), 10).unwrap();
    let mut mt = MongoMerkle::<MERKLE_DEPTH>::construct([0; 32], request.root, None);
    println!("update leaf processing ");
    mt.update_leaf_data_with_proof(index, &request.data.to_vec())
        .unwrap();
    println!("update leaf done");
}
