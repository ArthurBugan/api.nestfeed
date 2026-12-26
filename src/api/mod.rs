//! API module containing all versioned API endpoints
//!
//! This module organizes API endpoints by version to support
//! backward compatibility and gradual migration.

pub mod common;
pub mod v1;
pub mod v2;
pub mod v3;

#[cfg(test)]
mod route_tests;
