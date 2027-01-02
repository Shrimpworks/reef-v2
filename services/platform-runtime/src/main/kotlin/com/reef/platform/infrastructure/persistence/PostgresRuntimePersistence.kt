package com.reef.platform.infrastructure.persistence

import javax.sql.DataSource

/** Everything the runtime stores in Postgres. Each job has its own class. */
class PostgresRuntimePersistence private constructor(stores: PostgresStores) :
    RuntimePersistence,
    ReferenceDataStore by stores.reference,
    OrderRecordStore by stores.orders,
    CommandProjectionStore by stores.projection,
    ProjectionStatusStore by stores.status,
    VenueEventBatchStore by stores.batches,
    OrderLifecycleStore by stores.lifecycle,
    MarketDataStore by stores.marketData {
    constructor(
        dataSource: DataSource,
        names: PostgresRuntimeSqlNames = PostgresRuntimeSqlNames(),
        projectionDataSource: DataSource = dataSource,
        envLookup: (String) -> String? = { key -> System.getenv(key) }
    ) : this(PostgresStores(dataSource, names, projectionDataSource, envLookup))
}

private class PostgresStores(
    dataSource: DataSource,
    names: PostgresRuntimeSqlNames,
    projectionDataSource: DataSource,
    envLookup: (String) -> String?
) {
    init {
        for (source in setOf(dataSource, projectionDataSource)) {
            source.connection.use { PostgresSchemaValidator.validate(it, PostgresSchemaRequirements.runtime(names)) }
        }
    }

    val reference = PostgresReferenceData(dataSource, names, projectionDataSource)
    val orders = PostgresOrderRecords(dataSource, names, projectionDataSource)
    val projection = PostgresCommandProjection(dataSource, names, projectionDataSource, envLookup, orders)
    val status = PostgresProjectionStatus(dataSource, names, projectionDataSource)
    val batches = PostgresVenueEventBatches(dataSource, names, projectionDataSource)
    val lifecycle = PostgresOrderLifecycle(dataSource, names, projectionDataSource)
    val marketData = PostgresMarketData(dataSource, names, projectionDataSource, status, lifecycle)
}
