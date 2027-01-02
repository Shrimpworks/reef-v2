package com.reef.platform.infrastructure.persistence

import java.sql.Connection
import javax.sql.DataSource

/** The two databases, and how the classes below read from them. */
internal abstract class PostgresStore(
    private val dataSource: DataSource,
    protected val names: PostgresRuntimeSqlNames,
    private val projectionDataSource: DataSource
) {
    protected fun <T> queryList(
        sql: String,
        vararg params: String,
        connectionSupplier: () -> Connection = ::canonicalConnection,
        map: java.sql.ResultSet.() -> T
    ): List<T> {
        connectionSupplier().use { conn ->
            conn.prepareStatement(sql).use { ps ->
                params.forEachIndexed { idx, value -> ps.setString(idx + 1, value) }
                ps.executeQuery().use { rs ->
                    val rows = mutableListOf<T>()
                    while (rs.next()) rows.add(rs.map())
                    return rows
                }
            }
        }
    }

    protected fun <T> projectionQueryList(sql: String, vararg params: String, map: java.sql.ResultSet.() -> T): List<T> =
        queryList(sql, *params, connectionSupplier = ::projectionConnection, map = map)

    protected fun projectionStoreSeparated(): Boolean = projectionDataSource !== dataSource

    protected fun connection(): Connection = canonicalConnection()

    protected fun canonicalConnection(): Connection = dataSource.connection

    protected fun projectionConnection(): Connection = projectionDataSource.connection
}
