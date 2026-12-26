//! A Uniswap V3 pool with its deployed bytecode, moved by real swaps and mints.
use std::str::FromStr;

use alloy_primitives::{Address, Bytes, U256, hex, keccak256};
use evm_amm_state::adapters::storage::V3StorageLayout;
use evm_amm_state::adapters::{
    PoolKey, PoolRegistration, ProtocolMetadata, V3ImmutablePatchValues, V3Metadata,
    uniswap_v3_code_seed, uniswap_v3_max_liquidity_per_tick,
};
use evm_amm_state::revm::state::{AccountInfo, Bytecode};

use crate::chain::{Chain, Tx};
use crate::{TOKEN0, TOKEN1};

pub const POOL: Address = Address::repeat_byte(0xb0);
const HARNESS: Address = Address::repeat_byte(0xb1);
const FEE: u32 = 3_000;
const TICK_SPACING: i32 = 60;
const MAX_SQRT_PRICE: &str = "1461446703485210103287273052203988822378723970341";

fn word(address: Address) -> U256 {
    U256::from_be_slice(address.as_slice())
}

fn account(code: Bytes) -> AccountInfo {
    let code = Bytecode::new_raw(code);
    AccountInfo {
        nonce: 1,
        code_hash: code.hash_slow(),
        code: Some(code),
        ..AccountInfo::default()
    }
}

fn runtime(code: &str) -> Bytes {
    Bytes::from(hex::decode(code.trim()).expect("checked-in runtime"))
}

/// A pool at price one with liquidity in every range.
pub fn pool(chain: &Chain) -> PoolRegistration {
    let layout = V3StorageLayout::uniswap(TICK_SPACING);
    let mut immutables = V3ImmutablePatchValues::default()
        .with_pool_address(POOL)
        .with_factory(Address::repeat_byte(0xb2))
        .with_token0(TOKEN0)
        .with_token1(TOKEN1)
        .with_fee(FEE)
        .with_tick_spacing(TICK_SPACING);
    immutables.max_liquidity_per_tick = uniswap_v3_max_liquidity_per_tick(TICK_SPACING);
    let code = uniswap_v3_code_seed(POOL, &immutables).expect("complete immutables");
    let price = U256::from(1) << 96;
    let unlocked_with_one_observation =
        (U256::from(1) << 240) | (U256::from((1_u64 << 16) | 1) << 200);
    chain.install(
        POOL,
        account(code.runtime_bytecode),
        &[
            (layout.slot0_slot, price | unlocked_with_one_observation),
            (layout.liquidity_slot, U256::from(10_u128.pow(18))),
            (U256::from(8), U256::from(1) << 248),
        ],
    );

    let mut balance_key = [0_u8; 64];
    balance_key[12..32].copy_from_slice(POOL.as_slice());
    let balance_slot = U256::from_be_bytes(keccak256(balance_key).0);
    for token in [TOKEN0, TOKEN1] {
        chain.install(
            token,
            account(runtime(include_str!(
                "../fixtures/reference_swap_token_runtime.hex"
            ))),
            &[(balance_slot, U256::from(1) << 128)],
        );
    }
    chain.install(
        HARNESS,
        account(runtime(include_str!(
            "../fixtures/v3_reference_swap_harness_runtime.hex"
        ))),
        &[(U256::ZERO, word(TOKEN0)), (U256::from(1), word(TOKEN1))],
    );

    PoolRegistration::new(PoolKey::UniswapV3(POOL))
        .with_state_address(POOL)
        .with_metadata(ProtocolMetadata::UniswapV3(
            V3Metadata::default()
                .with_fee(FEE)
                .with_tick_spacing(TICK_SPACING)
                .with_storage_layout(layout),
        ))
}

/// Sell `amount` of the second token.
pub fn swap(amount: u64) -> Tx {
    let limit = U256::from_str(MAX_SQRT_PRICE).expect("decimal") - U256::from(1);
    call(
        "execute(address,bool,int256,uint160)",
        [U256::ZERO, U256::from(amount), limit],
    )
}

pub fn mint(tick_lower: i32, tick_upper: i32, amount: u64) -> Tx {
    let tick = |tick: i32| {
        let magnitude = U256::from(tick.unsigned_abs());
        if tick < 0 {
            magnitude.wrapping_neg()
        } else {
            magnitude
        }
    };
    call(
        "executeMint(address,int24,int24,uint128)",
        [tick(tick_lower), tick(tick_upper), U256::from(amount)],
    )
}

fn call(signature: &str, arguments: [U256; 3]) -> Tx {
    let mut data = keccak256(signature)[..4].to_vec();
    data.extend_from_slice(&word(POOL).to_be_bytes::<32>());
    data.extend(arguments.iter().flat_map(|word| word.to_be_bytes::<32>()));
    Tx::Call {
        to: HARNESS,
        data: data.into(),
    }
}
