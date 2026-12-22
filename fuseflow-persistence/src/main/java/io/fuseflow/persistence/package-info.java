/**
 * Storage SPI and Postgres reference backend.
 *
 * <p>M1 adds the store interfaces ({@code MetadataStore}, {@code ExecutionStore}, {@code
 * TaskStore}, {@code VisibilityStore}, {@code ArchivalStore}) and Postgres adapters. Flyway
 * migrations live in {@code db/migration}.
 */
package io.fuseflow.persistence;
