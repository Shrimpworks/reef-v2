package com.reef.platform.infrastructure.persistence

import com.reef.platform.domain.Account
import com.reef.platform.domain.ActorRoleBinding
import com.reef.platform.domain.Instrument
import com.reef.platform.domain.Participant
import com.reef.platform.domain.RoleDefinition
import com.reef.platform.domain.validQuoteCurrency
import javax.sql.DataSource

/** Instruments, participants, accounts and who may do what. */
internal class PostgresReferenceData(
    dataSource: DataSource,
    names: PostgresRuntimeSqlNames,
    projectionDataSource: DataSource
) : PostgresStore(dataSource, names, projectionDataSource), ReferenceDataStore {
    override fun saveInstrument(instrument: Instrument) {
        require(validQuoteCurrency(instrument.quoteCurrency)) { "invalid instrument quote currency" }
        connection().use { conn ->
            conn.prepareStatement("""
                INSERT INTO ${names.referenceInstruments}(instrument_id, symbol, quote_currency) VALUES (?, ?, ?)
                ON CONFLICT (instrument_id) DO UPDATE SET symbol = EXCLUDED.symbol
                WHERE ${names.referenceInstruments}.quote_currency = EXCLUDED.quote_currency
            """.trimIndent()).use { ps ->
                ps.setString(1, instrument.instrumentId)
                ps.setString(2, instrument.symbol)
                ps.setString(3, instrument.quoteCurrency)
                require(ps.executeUpdate() == 1) { "instrument quote currency is immutable" }
            }
        }
    }

    override fun saveParticipant(participant: Participant) {
        upsert("${names.referenceParticipants}", "participant_id", participant.participantId, participant.name)
    }

    override fun saveAccount(account: Account) {
        connection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ${names.referenceAccounts}(account_id, participant_id)
                VALUES (?, ?)
                ON CONFLICT (account_id) DO UPDATE SET participant_id = EXCLUDED.participant_id
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, account.accountId)
                ps.setString(2, account.participantId)
                ps.executeUpdate()
            }
        }
    }

    override fun saveRole(role: RoleDefinition) {
        connection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ${names.authRoles}(role_id, permissions)
                VALUES (?, ?)
                ON CONFLICT (role_id) DO UPDATE SET permissions = EXCLUDED.permissions
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, role.roleId)
                ps.setString(2, role.permissions.joinToString(","))
                ps.executeUpdate()
            }
        }
    }

    override fun saveActorRoleBinding(binding: ActorRoleBinding) {
        connection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ${names.authActorRoles}(actor_id, role_id)
                VALUES (?, ?)
                ON CONFLICT (actor_id, role_id) DO NOTHING
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, binding.actorId)
                ps.setString(2, binding.roleId)
                ps.executeUpdate()
            }
        }
    }

    override fun instruments(): List<Instrument> = queryList("SELECT instrument_id, symbol, quote_currency FROM ${names.referenceInstruments}") {
        Instrument(getString("instrument_id"), getString("symbol"), getString("quote_currency"))
    }

    override fun participants(): List<Participant> = queryList("SELECT participant_id, name FROM ${names.referenceParticipants}") {
        Participant(getString("participant_id"), getString("name"))
    }

    override fun accounts(): List<Account> = queryList("SELECT account_id, participant_id FROM ${names.referenceAccounts}") {
        Account(getString("account_id"), getString("participant_id"))
    }

    override fun roles(): List<RoleDefinition> = queryList("SELECT role_id, permissions FROM ${names.authRoles}") {
        RoleDefinition(
            roleId = getString("role_id"),
            permissions = getString("permissions").split(",").filter { it.isNotBlank() }
        )
    }

    override fun actorRoleBindings(actorId: String): List<ActorRoleBinding> {
        connection().use { conn ->
            conn.prepareStatement(
                "SELECT actor_id, role_id FROM ${names.authActorRoles} WHERE actor_id = ?"
            ).use { ps ->
                ps.setString(1, actorId)
                ps.executeQuery().use { rs ->
                    val out = mutableListOf<ActorRoleBinding>()
                    while (rs.next()) {
                        out.add(
                            ActorRoleBinding(
                                actorId = rs.getString("actor_id"),
                                roleId = rs.getString("role_id")
                            )
                        )
                    }
                    return out
                }
            }
        }
    }

    override fun hasInstrument(instrumentId: String): Boolean = exists("${names.referenceInstruments}", "instrument_id", instrumentId)

    override fun hasParticipant(participantId: String): Boolean = exists("${names.referenceParticipants}", "participant_id", participantId)

    override fun hasAccount(accountId: String): Boolean = exists("${names.referenceAccounts}", "account_id", accountId)

    override fun validateReferenceData(instrumentId: String, participantId: String, accountId: String): ReferenceDataValidation {
        connection().use { conn ->
            conn.prepareStatement(
                """
                SELECT instrument_exists, participant_exists, account_exists, account_belongs_to_participant, i.quote_currency
                FROM ${names.validateReferenceDataFunction}(?, ?, ?)
                LEFT JOIN ${names.referenceInstruments} i ON i.instrument_id = ?
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, instrumentId)
                ps.setString(2, participantId)
                ps.setString(3, accountId)
                ps.setString(4, instrumentId)
                ps.executeQuery().use { rs ->
                    rs.next()
                    return ReferenceDataValidation(
                        instrumentExists = rs.getBoolean("instrument_exists"),
                        participantExists = rs.getBoolean("participant_exists"),
                        accountExists = rs.getBoolean("account_exists"),
                        accountBelongsToParticipant = rs.getBoolean("account_belongs_to_participant"),
                        instrumentQuoteCurrency = rs.getString("quote_currency")
                    )
                }
            }
        }
    }

    private fun upsert(table: String, idColumn: String, idValue: String, secondValue: String) {
        val secondColumn = if (idColumn == "instrument_id") "symbol" else "name"
        connection().use { conn ->
            conn.prepareStatement(
                """
                INSERT INTO $table($idColumn, $secondColumn)
                VALUES (?, ?)
                ON CONFLICT ($idColumn) DO UPDATE SET $secondColumn = EXCLUDED.$secondColumn
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, idValue)
                ps.setString(2, secondValue)
                ps.executeUpdate()
            }
        }
    }

    private fun exists(table: String, idColumn: String, id: String): Boolean {
        connection().use { conn ->
            conn.prepareStatement("SELECT 1 FROM $table WHERE $idColumn = ?").use { ps ->
                ps.setString(1, id)
                ps.executeQuery().use { rs ->
                    return rs.next()
                }
            }
        }
    }
}
