//! Mirror of the KageRegistry.sol surface the indexer consumes: the 9 events

use alloy::sol;

sol! {
    #[sol(rpc)]
    contract KageRegistry {
        function solvers(address) external view returns (bytes32 noiseKey, uint256 stakedAmount, uint256 unlockTime, uint8 status, bool frozen);
        function solverCount() external view returns (uint256);
        function isActiveSolver(address _solver) external view returns (bool);

        event SolverRegistered(address indexed solver, bytes32 noiseKey, uint256 stake);
        event NoiseKeyUpdated(address indexed solver, bytes32 newNoiseKey);
        event StakeAdded(address indexed solver, uint256 amount);
        event SolverDeregistered(address indexed solver, uint256 unlockTime);
        event CooldownReset(address indexed solver, uint256 unlockTime);
        event Unstaked(address indexed solver, uint256 amount);
        event Slashed(address indexed solver, uint256 amount, address indexed slasher);
        event SolverFrozen(address indexed solver, address indexed by);
        event SolverUnfrozen(address indexed solver, address indexed by);
    }
}
