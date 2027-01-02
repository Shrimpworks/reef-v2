package com.reef.platform.infrastructure.persistence

import com.reef.platform.TestDatabase
import java.sql.Connection
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class PostgresMarketDataIndexedProjectionIntegrationTest {
    @Test
    fun snapshotsShowBestLevelsCurrencyAndEmptySidesAndReplayChangesNothing() {
        val url = TestDatabase.url
        val user = TestDatabase.user
        val password = TestDatabase.password
        val source = RuntimeDataSources.dataSource(url, user, password, "market-indexed-${UUID.randomUUID()}")
        try {
            source.connection.use { c ->
                c.seed("b1","both","BUY","10","2","USD")
                c.seed("b2","both","BUY","10","3","USD")
                c.seed("low","both","BUY","9","100","ZZZ")
                c.seed("a1","both","SELL","12","4","EUR")
                c.seed("a2","both","SELL","12","6","EUR")
                c.seed("high","both","SELL","13","100","USD")
                c.seed("buy","buyOnly","BUY","10","2","USD")
                c.seed("sell","sellOnly","SELL","12","4","EUR")
                c.seed("other","otherOnly","OTHER","5","1","JPY")
                c.seed("empty","empty","BUY","10","0","USD")
                c.seed("scaleA","scaled","BUY","10.0","2.0","USD")
                c.seed("scaleZ","scaled","BUY","10.00","3.00","USD")
                c.exec("INSERT INTO runtime.market_data_snapshots(projection_name,source_projection_name,instrument_id) VALUES ('market','old','empty'),('unrelated','old','empty')")
                val ids = listOf("both","buyOnly","sellOnly","otherOnly","empty","missing","scaled")
                c.refresh(ids)
                assertEquals("10|5|12|10|ZZZ",c.text("SELECT best_bid_price||'|'||best_bid_quantity||'|'||best_ask_price||'|'||best_ask_quantity||'|'||currency FROM runtime.market_data_snapshots WHERE instrument_id='both'"))
                assertEquals("10|2||",c.text("SELECT best_bid_price||'|'||best_bid_quantity||'|'||best_ask_price||'|'||best_ask_quantity FROM runtime.market_data_snapshots WHERE instrument_id='buyOnly'"))
                assertEquals("||12|4",c.text("SELECT best_bid_price||'|'||best_bid_quantity||'|'||best_ask_price||'|'||best_ask_quantity FROM runtime.market_data_snapshots WHERE instrument_id='sellOnly'"))
                assertEquals("|||JPY",c.text("SELECT best_bid_price||'|'||best_bid_quantity||'|'||best_ask_price||'|'||currency FROM runtime.market_data_snapshots WHERE instrument_id='otherOnly'"))
                assertEquals("10.00|5.00||USD",c.text("SELECT best_bid_price||'|'||best_bid_quantity||'|'||best_ask_price||'|'||currency FROM runtime.market_data_snapshots WHERE instrument_id='scaled'"), "one level, however its price was written")
                assertEquals("1",c.text("SELECT count(*) FROM runtime.market_data_snapshots WHERE instrument_id='empty' AND projection_name='unrelated'"))
                assertEquals("0",c.text("SELECT count(*) FROM runtime.market_data_snapshots WHERE projection_name='market' AND instrument_id IN ('empty','missing')"))
                c.exec("UPDATE runtime.order_lifecycle_state SET remaining_quantity_units='0',remaining_quantity_units_num=0,status='FILLED' WHERE order_id IN ('b1','b2')")
                c.refresh(ids)
                assertEquals("9|100|source|123|7",c.text("SELECT best_bid_price||'|'||best_bid_quantity||'|'||source_projection_name||'|'||last_partition_seq||'|'||lag FROM runtime.market_data_snapshots WHERE instrument_id='both'"))
                val before = c.rows()
                c.refresh(ids)
                assertEquals(before,c.rows(),"replayed invalidation preserves business state")
                c.exec("UPDATE runtime.order_lifecycle_state SET status='CANCELLED'")
                c.refresh(ids)
                assertEquals("0",c.text("SELECT count(*) FROM runtime.market_data_snapshots WHERE projection_name='market'"))
            }
        } finally {
            (source as? AutoCloseable)?.close()
        }
    }
    @Test
    fun idleMarketRefreshesCaughtUpMetadataOnlyAfterBothQueuesDrain() {
        val url = TestDatabase.url
        val user = TestDatabase.user
        val password = TestDatabase.password
        val source = RuntimeDataSources.dataSource(url, user, password, "market-metadata-${UUID.randomUUID()}")
        try {
            source.connection.use { c ->
                c.exec("INSERT INTO runtime.market_data_snapshots(projection_name,source_projection_name,instrument_id,last_partition_seq,lag) VALUES ('market','source','unchanged',10,7),('other','source','unchanged',10,7)")
                fun refresh(lag: Int = 0, batch: Int = 500) = c.text("SELECT runtime.runtime_project_market_data_snapshots('market','source',20,$lag,$batch)")
                fun metadata() = c.text("SELECT last_partition_seq||'|'||lag FROM runtime.market_data_snapshots WHERE projection_name='market'")
                assertEquals("0", refresh(batch = 0))
                assertEquals("10|7", metadata(), "disabled batch must not refresh")
                assertEquals("0", refresh(lag = 3))
                assertEquals("10|7", metadata(), "source still behind")
                c.exec("INSERT INTO runtime.order_lifecycle_dirty(order_id) VALUES ('pending')")
                assertEquals("0", refresh())
                assertEquals("10|7", metadata(), "lifecycle still behind")
                c.exec("DELETE FROM runtime.order_lifecycle_dirty")
                c.exec("INSERT INTO runtime.market_data_snapshot_dirty(instrument_id) VALUES ('pending')")
                source.connection.use { lock ->
                    lock.autoCommit = false
                    lock.exec("SELECT instrument_id FROM runtime.market_data_snapshot_dirty FOR UPDATE")
                    assertEquals("0", refresh())
                    assertEquals("10|7", metadata(), "another market caller holds dirty work")
                    lock.rollback()
                }
                c.exec("DELETE FROM runtime.market_data_snapshot_dirty")
                assertEquals("0", refresh(), "metadata refresh is not a processed instrument")
                assertEquals("20|0", metadata(), "idle snapshots must report the caught-up source")
                assertEquals("10|7", c.text("SELECT last_partition_seq||'|'||lag FROM runtime.market_data_snapshots WHERE projection_name='other'"))
                c.exec("UPDATE runtime.market_data_snapshots SET last_partition_seq=30 WHERE projection_name='market'")
                assertEquals("0", refresh())
                assertEquals("30|0", metadata(), "older source observation must not regress metadata")
                c.exec("UPDATE runtime.market_data_snapshots SET source_projection_name='different',last_partition_seq=10,lag=7 WHERE projection_name='market'")
                assertEquals("0", refresh())
                assertEquals("10|7", metadata(), "different source namespace must not be relabeled")
                c.exec("UPDATE runtime.market_data_snapshots SET source_projection_name='source',last_partition_seq=20,lag=0 WHERE projection_name='market'")
                val version = c.text("SELECT xmin::text FROM runtime.market_data_snapshots WHERE projection_name='market'")
                assertEquals("0", refresh())
                assertEquals(version, c.text("SELECT xmin::text FROM runtime.market_data_snapshots WHERE projection_name='market'"), "repeated idle poll must not rewrite")
            }
        } finally {
            (source as? AutoCloseable)?.close()
        }
    }
    /** Marks [ids] as changed and works off the queue, which must then be empty. */
    private fun Connection.refresh(ids: List<String>) {
        ids.forEach { exec("INSERT INTO runtime.market_data_snapshot_dirty(instrument_id) VALUES ('$it') ON CONFLICT DO NOTHING") }
        assertEquals(ids.size.toString(), text("SELECT runtime.runtime_project_market_data_snapshots('market','source',123,7,500)"))
        assertEquals("0", text("SELECT count(*) FROM runtime.market_data_snapshot_dirty"))
        assertEquals("0", text("SELECT runtime.runtime_project_market_data_snapshots('market','source',123,7,500)"))
    }
    private fun Connection.seed(id:String,instrument:String,side:String,price:String,quantity:String,currency:String)=exec("""
        INSERT INTO runtime.order_lifecycle_state(order_id,engine_order_id,instrument_id,participant_id,account_id,side,order_type,
        original_quantity_units,remaining_quantity_units,filled_quantity_units,limit_price,currency,time_in_force,status,
        accepted_at,last_event_at,original_quantity_units_num,remaining_quantity_units_num,filled_quantity_units_num,limit_price_num)
        VALUES ('$id','$id','$instrument','participant','account','$side','LIMIT','$quantity','$quantity','0','$price','$currency','GTC','OPEN',
        '2026-09-24T00:00:00Z','2026-09-24T00:00:00Z',$quantity,$quantity,0,$price)
    """.trimIndent())
    private fun Connection.exec(sql:String)=createStatement().use { it.execute(sql) }
    private fun Connection.text(sql:String):String=createStatement().use { s -> s.executeQuery(sql).use { r -> assertTrue(r.next());r.getString(1) } }
    private fun Connection.rows():List<String> = createStatement().use { stmt ->
        stmt.executeQuery("SELECT (to_jsonb(t)-'updated_at')::text FROM runtime.market_data_snapshots t ORDER BY projection_name,instrument_id").use { r -> buildList { while(r.next())add(r.getString(1)) } }
    }
}
