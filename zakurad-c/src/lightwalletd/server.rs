//! In-process `LightwalletdRPC` service wrapper for `CompactTxStreamer`.

use tower::util::BoxCloneSyncService;
use zakura_chain::{chain_tip::ChainTip, parameters::Network};
use zakura_node_services::mempool::MempoolService;
use zakura_rpc::methods::RpcServer as RpcMethods;
use zakura_state::ReadState;

use super::compact_tx_streamer_server::CompactTxStreamerServer;
use crate::grpc::BoxedService;

/// Lightwalletd gRPC service backed by in-process Zakura node services.
#[derive(Clone)]
pub struct LightwalletdRPC<Rpc, ReadStateService, Mempool, Tip>
where
    Rpc: RpcMethods + Clone + Send + Sync + 'static,
    ReadStateService: ReadState,
    Mempool: MempoolService,
    Tip: ChainTip + Clone + Send + Sync + 'static,
{
    pub(crate) rpc: Rpc,
    pub(crate) read_state: ReadStateService,
    pub(crate) mempool: Mempool,
    pub(crate) latest_chain_tip: Tip,
    pub(crate) network: Network,
}

impl<Rpc, ReadStateService, Mempool, Tip> LightwalletdRPC<Rpc, ReadStateService, Mempool, Tip>
where
    Rpc: RpcMethods + Clone + Send + Sync + 'static,
    ReadStateService: ReadState,
    Mempool: MempoolService,
    Tip: ChainTip + Clone + Send + Sync + 'static,
{
    pub fn into_boxed_service(self) -> BoxedService {
        BoxCloneSyncService::new(CompactTxStreamerServer::new(self))
    }
}
