//! Common API utilities shared across versions
//!
//! This module contains shared functionality that can be
//! used across different API versions.

pub mod cache;
pub mod compression;
pub mod group_copy;
pub mod limits;
pub mod metrics;
pub mod middleware;
pub mod permissions;
pub mod responses;
pub mod tracing;
pub mod utils;
pub mod validation;

use serde::{Deserialize, Serialize};
use sqlx::prelude::FromRow;

/// Standard API response wrapper
#[derive(Debug, Serialize, Deserialize)]
pub struct ApiResponse<T> {
    pub success: bool,
    pub data: Option<T>,
    pub message: Option<String>,
    pub errors: Option<Vec<String>>,
}

impl<T> ApiResponse<T> {
    pub fn success(data: T) -> Self {
        Self {
            success: true,
            data: Some(data),
            message: None,
            errors: None,
        }
    }

    pub fn error(message: String) -> Self {
        Self {
            success: false,
            data: None,
            message: Some(message),
            errors: None,
        }
    }
}

/// Standard pagination parameters
#[derive(Debug, Deserialize)]
pub struct PaginationParams {
    pub page: Option<u32>,
    pub limit: Option<u32>,
    pub search: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, FromRow, Clone)]
pub struct PaginatedResponse<T> {
    pub data: Vec<T>,
    pub pagination: PaginationInfo,
}

#[derive(Debug, Serialize, Deserialize, FromRow, Clone)]
#[serde(rename_all = "camelCase")]
pub struct PaginationInfo {
    pub page: u32,
    pub limit: u32,
    pub total: i64,
    pub total_pages: u32,
    pub has_next: bool,
    pub has_prev: bool,
}

impl PaginationInfo {
    pub fn new(page: u32, limit: u32, total: i64) -> Self {
        let total_pages = (total.max(0) as u64).div_ceil(limit.max(1) as u64) as u32;
        Self {
            page,
            limit,
            total,
            total_pages,
            has_next: page < total_pages,
            has_prev: page > 1,
        }
    }
}

/// `(page, limit, offset)` from query params: page is at least 1, limit is
/// `default_limit` when absent and kept within `1..=max_limit`.
pub fn page_window(
    page: Option<u32>,
    limit: Option<u32>,
    default_limit: u32,
    max_limit: u32,
) -> (u32, u32, u32) {
    let page = page.unwrap_or(1).max(1);
    let limit = limit.unwrap_or(default_limit).clamp(1, max_limit);
    (page, limit, (page - 1) * limit)
}

impl Default for PaginationParams {
    fn default() -> Self {
        Self {
            page: Some(1),
            limit: Some(20),
            search: None,
        }
    }
}

#[cfg(test)]
mod pagination_tests {
    use super::*;

    #[test]
    fn window_and_info() {
        assert_eq!(page_window(None, None, 25, 100), (1, 25, 0));
        assert_eq!(page_window(Some(0), Some(500), 25, 100), (1, 100, 0));
        assert_eq!(page_window(Some(3), Some(10), 25, 100), (3, 10, 20));

        let info = PaginationInfo::new(2, 10, 21);
        assert_eq!(
            (info.total_pages, info.has_next, info.has_prev),
            (3, true, true)
        );
        let empty = PaginationInfo::new(1, 10, 0);
        assert_eq!(
            (empty.total_pages, empty.has_next, empty.has_prev),
            (0, false, false)
        );
    }
}
