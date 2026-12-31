//! Fork parity (ignored): each reviewed fork cold-starts a real pool past its runtime-code proof
//! and quotes exactly like the venue's own quoter. Needs `RPC_URL_1`, `RPC_URL_999`, `RPC_URL_4663`.

use std::sync::Arc;

use alloy_primitives::{Address, Bytes, U256, address};
use alloy_sol_types::SolCall;
use anyhow::{Result, anyhow, ensure};
use evm_amm_state::adapters::storage::V3StorageLayout;
use evm_amm_state::adapters::{
    AdapterRegistry, AmmAdapter, CallOutcome, CallTxContext, ColdStartOutcome, ColdStartPolicy,
    ConcentratedLiquidityAdapter, PoolKey, PoolRegistration, ProtocolMetadata, SimConfig,
    UniswapV2Adapter, UniswapV2Metadata, V3Metadata, overlay_call_raw_with_context,
};
use evm_amm_state::alloy_eips::BlockId;
use evm_amm_state::alloy_network::{AnyNetwork, TransactionBuilder};
use evm_amm_state::alloy_provider::{Provider, RootProvider};
use evm_amm_state::alloy_rpc_types_eth::TransactionRequest;
use evm_fork_cache::cache::{EvmCache, EvmOverlay};

alloy_sol_types::sol! {
    function getAmountsOut(uint256 amountIn, address[] path) returns (uint256[] amounts);
    struct V3Params { address tokenIn; address tokenOut; uint256 amountIn; uint24 fee; uint160 sqrtPriceLimitX96; }
    function quoteExactInputSingle(V3Params params) returns (uint256 amountOut, uint160 after_, uint32 ticks, uint256 gas);
    function quoteExactInputSingleV3(address pool, address tokenIn, uint256 amountIn, uint160 limit)
        returns (uint256 amountOut, uint160 after_, uint32 ticks);
}

const WETH: Address = address!("C02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2");
const USDC: Address = address!("A0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48");
const WHYPE: Address = address!("5555555555555555555555555555555555555555");
const USDT0: Address = address!("B8CE59FC3717ada4C02eaDF9682A9e934F625ebb");

struct Chain {
    provider: Arc<RootProvider<AnyNetwork>>,
    block: BlockId,
}

impl Chain {
    async fn at_head(chain_id: u64) -> Result<Self> {
        let url = std::env::var(format!("RPC_URL_{chain_id}"))?;
        // The URL holds a key, so parse errors are not forwarded
        let url = url.parse().map_err(|_| anyhow!("bad RPC url"))?;
        let provider = Arc::new(RootProvider::<AnyNetwork>::new_http(url));
        let block = BlockId::number(provider.get_block_number().await? - 5);

        Ok(Self { provider, block })
    }

    async fn cache(&self) -> EvmCache {
        let mut cache = EvmCache::at_block(Arc::clone(&self.provider), self.block).await;
        // HyperEVM's small blocks are below revm's default transaction gas limit
        cache.set_block_gas_limit(Some(u64::MAX));
        cache
    }

    async fn call<C: SolCall>(&self, to: Address, call: C) -> Result<C::Return> {
        let request = TransactionRequest::default()
            .with_to(to)
            .with_input(Bytes::from(call.abi_encode()));
        let output = self.provider.call(request.into()).block(self.block).await?;

        Ok(C::abi_decode_returns(&output)?)
    }

    async fn cold_start(
        &self,
        adapter: Arc<dyn AmmAdapter>,
        pool: &mut PoolRegistration,
    ) -> Result<EvmCache> {
        let mut registry = AdapterRegistry::new();
        registry.register_adapter(adapter)?;
        let mut cache = self.cache().await;

        let outcome = registry.cold_start(pool, &mut cache, ColdStartPolicy::Eager)?;
        let ready = matches!(
            &outcome,
            ColdStartOutcome::Ready(report)
                if report.code_seeds.as_ref().is_none_or(|seeds| seeds.mismatched.is_empty())
        );
        ensure!(ready, "cold start: {outcome:?}");

        Ok(cache)
    }

    async fn quote(
        &self,
        adapter: Arc<dyn AmmAdapter>,
        mut pool: PoolRegistration,
        [token_in, token_out]: [Address; 2],
        amount_in: U256,
    ) -> Result<U256> {
        let mut cache = self.cold_start(Arc::clone(&adapter), &mut pool).await?;
        let quote = adapter.simulate_swap(
            &pool,
            &mut cache,
            token_in,
            token_out,
            amount_in,
            &SimConfig::default(),
        )?;
        Ok(quote.amount_out)
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs RPC_URL_1 and RPC_URL_999"]
async fn v2_forks_quote_like_their_router() -> Result<()> {
    let forks = [
        (
            1,
            address!("C0AEe478e3658e2610c5F7A4A2E1777cE9e4f2Ac"),
            address!("d9e1cE17f2641f24aE83637ab66a2cca9C378B9F"),
            address!("397FF1542f962076d0BFE58eA045FfA2d347ACa0"),
            [USDC, WETH],
        ),
        (
            1,
            address!("1097053Fd2ea711dad45caCcc45EfF7548fCB362"),
            address!("EfF92A263d31888d860bD50809A8D171709b7b1c"),
            address!("2E8135bE71230c6B1B4045696d41C09Db0414226"),
            [USDC, WETH],
        ),
        (
            999,
            address!("b0D032B6cC82e37488497781338f359cE8CC40e0"),
            address!("b929E50f930841414c398E653b89638516094D09"),
            address!("8b87761771519e29bDE8f75746514c1A8F2C3C83"),
            [WHYPE, USDT0],
        ),
    ];

    for (chain_id, factory, router, pair, path) in forks {
        let chain = Chain::at_head(chain_id).await?;
        let amount_in = U256::from(1_000_000_u64);
        let metadata = UniswapV2Metadata::default()
            .with_factory(factory)
            .with_router(router);
        let pool = PoolRegistration::new(PoolKey::UniswapV2(pair))
            .with_state_address(pair)
            .with_metadata(ProtocolMetadata::UniswapV2(metadata));

        let ours = chain
            .quote(Arc::new(UniswapV2Adapter::default()), pool, path, amount_in)
            .await?;
        let theirs = chain
            .call(
                router,
                getAmountsOutCall {
                    amountIn: amount_in,
                    path: path.to_vec(),
                },
            )
            .await?;
        assert_eq!(Some(&ours), theirs.last(), "factory {factory}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs RPC_URL_999"]
async fn v3_forks_quote_like_their_quoter() -> Result<()> {
    let forks = [
        (
            address!("Ff7B3e8C00e57ea31477c32A5B52a58Eea47b072"),
            address!("239F11a7A3E08f2B8110D4CA9F6B95d4c8865258"),
            address!("161fB7d6c764f81DAE581E8a4981772750416727"),
        ),
        (
            address!("B1c0fa0B789320044A6F623cFe5eBda9562602E3"),
            address!("03A918028f22D9E1473B7959C927AD7425A45C7C"),
            address!("56aBfaf40F5B7464e9cC8cFF1af13863D6914508"),
        ),
    ];
    let chain = Chain::at_head(999).await?;

    for (factory, quoter, address) in forks {
        let amount_in = U256::from(10_u64).pow(U256::from(18));
        let metadata = V3Metadata::default()
            .with_factory(factory)
            .with_quoter(quoter)
            .with_token0(WHYPE)
            .with_token1(USDT0)
            .with_fee(3000)
            .with_tick_spacing(60)
            .with_storage_layout(V3StorageLayout::uniswap(60));
        let pool = PoolRegistration::new(PoolKey::UniswapV3(address))
            .with_state_address(address)
            .with_metadata(ProtocolMetadata::UniswapV3(metadata));

        let adapter = Arc::new(ConcentratedLiquidityAdapter::default());
        let ours = chain
            .quote(adapter, pool, [WHYPE, USDT0], amount_in)
            .await?;
        let params = V3Params {
            tokenIn: WHYPE,
            tokenOut: USDT0,
            amountIn: amount_in,
            fee: alloy_primitives::aliases::U24::from(3000),
            sqrtPriceLimitX96: Default::default(),
        };
        let theirs = chain
            .call(quoter, quoteExactInputSingleCall { params })
            .await?;
        assert_eq!(ours, theirs.amountOut, "factory {factory}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs RPC_URL_4663"]
async fn aero_cl_on_robinhood_quotes_like_the_metaquoter() -> Result<()> {
    let factory = address!("c63d7338c178e805c544b8f897066bd3bbcbe136");
    let metaquoter = address!("1ddfec5058180c207f55bb77d95acdd0d8227868");
    let address = address!("dcd2043fFB830072A10C692b38E1EB0A2ce45F8F");
    let [token0, token1] = [
        address!("2E8c31162b855A2ffa90F6F8634643Ad6F111e18"),
        address!("5fc5360D0400a0Fd4f2af552ADD042D716F1d168"),
    ];
    let chain = Chain::at_head(4663).await?;
    let amount_in = U256::from(1_000_000_u64);
    let metadata = V3Metadata::default()
        .with_factory(factory)
        .with_metaquoter(metaquoter)
        .with_token0(token0)
        .with_token1(token1)
        .with_tick_spacing(100)
        .with_gauge(address!("220D17d3260f130a4F91A1BA2d21F8F75f624942"))
        .with_storage_layout(V3StorageLayout::aero_cl(100));
    let pool = PoolRegistration::new(PoolKey::Slipstream(address))
        .with_state_address(address)
        .with_metadata(ProtocolMetadata::Slipstream(metadata));

    let adapter = Arc::new(ConcentratedLiquidityAdapter::default());
    let mut pool = pool;
    let mut cache = chain.cold_start(adapter, &mut pool).await?;

    // Only an overlay applies the `ArbSys` override; the live cache runs the chain's `0xfe`
    let backend = cache.unchecked_backend().clone();
    let mut overlay = EvmOverlay::new(cache.snapshot(), Some(backend));
    let quote = quoteExactInputSingleV3Call {
        pool: address,
        tokenIn: token1,
        amountIn: amount_in,
        limit: Default::default(),
    };
    let outcome = overlay_call_raw_with_context(
        &mut overlay,
        Address::ZERO,
        metaquoter,
        quote.abi_encode().into(),
        &ConcentratedLiquidityAdapter::aero_cl_quote_code_overrides(&pool),
        &CallTxContext::default(),
    )?;
    let CallOutcome::Success { output, .. } = outcome else {
        return Err(anyhow!("overlay quote: {outcome:?}"));
    };
    let ours = quoteExactInputSingleV3Call::abi_decode_returns(&output)?.amountOut;

    let call = quoteExactInputSingleV3Call {
        pool: address,
        tokenIn: token1,
        amountIn: amount_in,
        limit: Default::default(),
    };
    let theirs = chain.call(metaquoter, call).await?;
    assert_eq!(ours, theirs.amountOut);
    Ok(())
}
