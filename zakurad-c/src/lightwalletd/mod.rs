//! An in-process `CompactTxStreamer` implementation backed by Zakura services.

use zakura_chain::{
    orchard,
    serialization::ZcashSerialize,
    transaction,
    transaction::Transaction,
};
use zakura_node_services::block_memory::BlockHandle;

pub mod methods;
pub mod server;

#[allow(missing_docs, clippy::all)]
mod wire {
    tonic::include_proto!("cash.z.wallet.sdk.rpc");
}
pub use wire::*;

/// The number of bytes of an encrypted note ciphertext included in compact
/// outputs and actions, from the `compact_formats.proto` specification.
const COMPACT_CIPHERTEXT_SIZE: usize = 52;

/// Returns true if the transaction contains any data that belongs in a
/// [`CompactTx`]: Sapling spends or outputs, or Orchard or Ironwood actions.
pub fn has_compact_data(tx: &Transaction) -> bool {
    tx.sapling_nullifiers().next().is_some()
        || tx.sapling_outputs().next().is_some()
        || tx.orchard_actions().next().is_some()
        || tx.ironwood_actions().next().is_some()
}

/// Returns true if the transaction contains any nullifiers, so it belongs in a
/// nullifiers-only [`CompactBlock`].
pub fn has_nullifiers(tx: &Transaction) -> bool {
    tx.sapling_nullifiers().next().is_some()
        || tx.orchard_actions().next().is_some()
        || tx.ironwood_actions().next().is_some()
}

/// Builds a [`CompactOrchardAction`] from an Orchard/Ironwood [`orchard::Action`].
fn compact_action(action: &orchard::Action, nullifiers_only: bool) -> CompactOrchardAction {
    let mut compact_action = CompactOrchardAction {
        nullifier: <[u8; 32]>::from(action.nullifier).to_vec(),
        ..Default::default()
    };

    if !nullifiers_only {
        let epk = action
            .ephemeral_key
            .zcash_serialize_to_vec()
            .expect("ephemeral key serialization is infallible");
        let enc = action
            .enc_ciphertext
            .zcash_serialize_to_vec()
            .expect("encrypted note serialization is infallible");
        compact_action.cmx = <[u8; 32]>::from(action.cm_x).to_vec();
        compact_action.ephemeral_key = epk;
        compact_action.ciphertext = enc[..COMPACT_CIPHERTEXT_SIZE].to_vec();
    }

    compact_action
}

impl CompactBlock {
    /// Builds a [`CompactBlock`] from a full block and the note commitment tree sizes
    /// at the end of that block.
    pub fn from_block(
        block: &BlockHandle,
        hash: zakura_chain::block::Hash,
        height: zakura_chain::block::Height,
        sapling_tree_size: u64,
        orchard_tree_size: u64,
        ironwood_tree_size: u64,
        nullifiers_only: bool,
    ) -> Self {
        let vtx = block
            .transactions()
            .enumerate()
            .filter(|(_, tx)| {
                if nullifiers_only {
                    has_nullifiers(&*tx)
                } else {
                    has_compact_data(&*tx)
                }
            })
            .map(|(index, tx)| {
                CompactTx::from_transaction(index as u64, tx.hash(), &*tx, nullifiers_only)
            })
            .collect();

        CompactBlock {
            proto_version: 0,
            height: height.0.into(),
            hash: hash.0.to_vec(),
            prev_hash: block.view().header().previous_block_hash.0.to_vec(),
            time: block.view().header().time.timestamp() as u32,
            header: Vec::new(),
            vtx,
            chain_metadata: Some(ChainMetadata {
                sapling_commitment_tree_size: sapling_tree_size as u32,
                orchard_commitment_tree_size: orchard_tree_size as u32,
                ironwood_commitment_tree_size: ironwood_tree_size as u32,
            }),
        }
    }
}

impl CompactTx {
    /// Builds a [`CompactTx`] from a transaction, its mined txid, and its block index.
    pub fn from_transaction(
        index: u64,
        hash: transaction::Hash,
        tx: &Transaction,
        nullifiers_only: bool,
    ) -> Self {
        let spends = tx
            .sapling_nullifiers()
            .map(|nullifier| CompactSaplingSpend {
                nf: <[u8; 32]>::from(*nullifier).to_vec(),
            })
            .collect();

        let outputs = if nullifiers_only {
            Vec::new()
        } else {
            tx.sapling_outputs()
                .map(|output| {
                    let epk = output
                        .ephemeral_key
                        .zcash_serialize_to_vec()
                        .expect("sapling ephemeral key serialization is infallible");
                    let enc = output
                        .enc_ciphertext
                        .zcash_serialize_to_vec()
                        .expect("sapling ciphertext serialization is infallible");
                    CompactSaplingOutput {
                        cmu: output.cm_u.to_bytes().to_vec(),
                        ephemeral_key: epk,
                        ciphertext: enc[..COMPACT_CIPHERTEXT_SIZE].to_vec(),
                    }
                })
                .collect()
        };

        let actions = tx
            .orchard_actions()
            .map(|action| compact_action(action, nullifiers_only))
            .collect();

        let ironwood_actions = tx
            .ironwood_actions()
            .map(|action| compact_action(action, nullifiers_only))
            .collect();

        CompactTx {
            index,
            hash: hash.0.to_vec(),
            fee: 0,
            spends,
            outputs,
            actions,
            ironwood_actions,
        }
    }
}
