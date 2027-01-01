// Black-box tests of an intake service in front of the engine: HTTP only, so any
// intake that keeps the contract can be swapped in. Run with ./run.sh.
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import net from 'node:net'
import { after, before, test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'

const intake = process.env.INTAKE_URL ?? 'http://localhost:8080'
const enginePort = Number(process.env.ENGINE_PORT ?? 9081)
const proxyPort = Number(process.env.PROXY_PORT ?? 9082) // intake must call the engine here

// A TCP proxy between intake and engine that can swallow the engine's replies.
const sockets = new Set()
let dropReplies = false
const proxy = net.createServer((client) => {
  const engine = net.connect(enginePort, '127.0.0.1')
  for (const s of [client, engine]) {
    sockets.add(s)
    s.on('error', () => {})
    s.on('close', () => { sockets.delete(s); client.destroy(); engine.destroy() })
  }
  client.on('data', (d) => engine.write(d))
  engine.on('data', (d) => { if (!dropReplies) client.write(d) })
})
const cutConnections = () => { for (const s of sockets) s.destroy() }

async function post(path, body, headers = {}) {
  const response = await fetch(intake + path, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: typeof body === 'string' ? body : JSON.stringify(body),
    signal: AbortSignal.timeout(15_000),
  })
  const text = await response.text()
  let json = null
  try { json = JSON.parse(text) } catch { /* not JSON */ }
  return { status: response.status, json, text }
}

const internal = { 'X-Reef-Internal-Route': 'true' }

before(async () => {
  await new Promise((resolve) => proxy.listen(proxyPort, '127.0.0.1', resolve))
  const seed = async (path, body) => {
    const r = await post(path, body, internal)
    assert.equal(r.status, 200, `seeding ${path}: ${r.status} ${r.text}`)
  }
  await seed('/reference/instruments', { instrumentId: 'ACME', symbol: 'ACME', assetClass: 'US_EQ', currency: 'USD' })
  for (const who of ['a', 'b']) {
    await seed('/reference/participants', { participantId: `participant-${who}`, name: who })
    await seed('/reference/accounts', { accountId: `account-${who}`, participantId: `participant-${who}`, accountType: 'HOUSE' })
  }
  await seed('/auth/roles', { roleId: 'trader', permissions: 'order.submit,order.cancel,order.modify' })
  for (const who of ['a', 'b']) await seed('/auth/actor-roles', { actorId: `actor-${who}`, roleId: 'trader' })
})

after(() => { cutConnections(); proxy.close() })

// Every test trades in its own venue session, so books never mix.
function market() {
  const session = `session-${randomUUID()}`
  const scope = { runId: `run-${session}`, venueSessionId: session, instrumentId: 'ACME' }
  const command = (who) => {
    const id = randomUUID()
    return {
      commandId: `cmd-${id}`, traceId: `trace-${id}`, correlationId: `corr-${id}`,
      actorId: `actor-${who}`, participantId: `participant-${who}`, accountId: `account-${who}`,
      occurredAt: '2026-01-02T03:04:05Z', ...scope,
    }
  }
  const send = async (route, body, key = randomUUID()) =>
    post(`/api/v1/orders/${route}`, body, { 'X-Client-Id': 'blackbox', 'Idempotency-Key': key })
  const order = (who, side, quantityUnits, limitPrice, extra = {}) => ({
    ...command(who), orderId: `order-${randomUUID()}`, side, orderType: 'LIMIT',
    quantityUnits: String(quantityUnits), limitPrice: String(limitPrice), currency: 'USD', timeInForce: 'DAY', ...extra,
  })
  return {
    send,
    order,
    submit: (body, key) => send('submit', body, key),
    cancel: (who, orderId) => send('cancel', { ...command(who), orderId, reason: 'test' }),
    modify: (who, orderId, quantityUnits, limitPrice) =>
      send('modify', { ...command(who), orderId, quantityUnits: String(quantityUnits), limitPrice: String(limitPrice) }),
  }
}

const accepted = (r) => { assert.equal(r.status, 200, r.text); assert.ok(r.json.accepted, r.text); return r.json }
const rejected = (r, code) => { assert.equal(r.json?.rejected?.code, code, `${r.status} ${r.text}`) }

test('a limit order is accepted and does not trade on its own', async () => {
  const m = market()
  const body = accepted(await m.submit(m.order('a', 'BUY', 100, 10_000_000_000)))
  assert.deepEqual(body.trades, [])
})

test('crossing orders trade at the resting price', async () => {
  const m = market()
  const sell = m.order('a', 'SELL', 100, 10_000_000_000)
  const buy = m.order('b', 'BUY', 60, 11_000_000_000)
  accepted(await m.submit(sell))
  const { trades } = accepted(await m.submit(buy))
  assert.equal(trades.length, 1)
  assert.deepEqual(
    [trades[0].buyOrderId, trades[0].sellOrderId, trades[0].quantityUnits, trades[0].price],
    [buy.orderId, sell.orderId, '60', '10000000000'])
})

test('a cancelled order cannot be cancelled again', async () => {
  const m = market()
  const o = m.order('a', 'BUY', 100, 10_000_000_000)
  accepted(await m.submit(o))
  accepted(await m.cancel('a', o.orderId))
  rejected(await m.cancel('a', o.orderId), 'INVALID_STATE')
})

test('a participant cannot cancel another participant\'s order', async () => {
  const m = market()
  const o = m.order('a', 'BUY', 100, 10_000_000_000)
  accepted(await m.submit(o))
  rejected(await m.cancel('b', o.orderId), 'ORDER_CONTEXT_MISMATCH')
  accepted(await m.cancel('a', o.orderId))
})

test('a modified price can make an order trade', async () => {
  const m = market()
  accepted(await m.submit(m.order('a', 'SELL', 10, 12_000_000_000)))
  const buy = m.order('b', 'BUY', 10, 10_000_000_000)
  accepted(await m.submit(buy))
  const { trades } = accepted(await m.modify('b', buy.orderId, 10, 12_000_000_000))
  assert.equal(trades.length, 1)
})

test('the unfilled part of an immediate-or-cancel order is cancelled', async () => {
  const m = market()
  accepted(await m.submit(m.order('a', 'SELL', 10, 10_000_000_000)))
  const body = accepted(await m.submit(m.order('b', 'BUY', 25, 10_000_000_000, { timeInForce: 'IOC' })))
  assert.equal(body.cancelled?.cancelledQuantityUnits, '15')
})

test('an owner cannot trade with itself', async () => {
  const m = market()
  accepted(await m.submit(m.order('a', 'SELL', 10, 10_000_000_000)))
  rejected(await m.submit(m.order('a', 'BUY', 10, 10_000_000_000)), 'SELF_TRADE_PREVENTION')
})

test('bad requests are refused before they reach the engine', async (t) => {
  const m = market()
  const good = () => m.order('a', 'BUY', 1, 10_000_000_000)
  const cases = {
    'a missing field': { ...good(), side: undefined },
    'an unknown field': { ...good(), colour: 'red' },
    'a negative quantity': { ...good(), quantityUnits: '-1' },
    'a time that is not RFC 3339': { ...good(), occurredAt: 'yesterday' },
    'another currency': { ...good(), currency: 'EUR' },
    'text that is not JSON': '{"orderId":',
  }
  for (const [name, body] of Object.entries(cases)) {
    await t.test(name, async () => {
      const r = await m.send('submit', body)
      assert.equal(r.status, 400, r.text)
    })
  }
})

test('permissions and reference data are enforced', async (t) => {
  const m = market()
  const good = () => m.order('a', 'BUY', 1, 10_000_000_000)
  const cases = {
    'an actor with no role': { ...good(), actorId: 'nobody' },
    'an account of another participant': { ...good(), accountId: 'account-b' },
    'an unknown participant': { ...good(), participantId: 'participant-z' },
    'an unknown instrument': { ...good(), instrumentId: 'NOPE' },
  }
  for (const [name, body] of Object.entries(cases)) {
    await t.test(name, async () => {
      const r = await m.submit(body)
      assert.ok(!r.json?.accepted, `accepted: ${r.text}`)
      assert.ok(r.json?.rejected || r.status >= 400, `${r.status} ${r.text}`)
    })
  }
})

test('a write without a client id or an idempotency key is refused', async () => {
  const o = market().order('a', 'BUY', 1, 10_000_000_000)
  assert.equal((await post('/api/v1/orders/submit', o, { 'Idempotency-Key': randomUUID() })).status, 401)
  assert.equal((await post('/api/v1/orders/submit', o, { 'X-Client-Id': 'blackbox' })).status, 400)
})

test('a repeated request does not place a second order', async () => {
  const m = market()
  const sell = m.order('a', 'SELL', 10, 10_000_000_000)
  const key = randomUUID()
  accepted(await m.submit(sell, key))
  const again = await m.submit(sell, key)
  assert.ok(!again.json?.rejected, again.text)
  // Only the one order of 10 is there to buy.
  const { trades } = accepted(await m.submit(m.order('b', 'BUY', 100, 10_000_000_000)))
  assert.deepEqual(trades.map((t) => t.quantityUnits), ['10'])
})

test('after a lost engine reply, a retry reports what really happened', { timeout: 40_000 }, async () => {
  const m = market()
  accepted(await m.submit(m.order('a', 'BUY', 1, 1_000_000_000))) // the connection is up
  const sell = m.order('a', 'SELL', 10, 10_000_000_000)
  const key = randomUUID()

  dropReplies = true // the engine gets the order, intake never hears back
  const lost = await m.submit(sell, key).catch((e) => ({ status: 0, text: String(e) }))
  dropReplies = false
  cutConnections()
  assert.ok(!lost.json?.accepted && !lost.json?.rejected, `intake claimed an outcome: ${lost.text}`)

  // Intake may not have noticed the cut yet and send a retry into it. It then says 503, and a client tries again.
  let retry = await m.submit(sell, key)
  for (let again = 0; again < 10 && retry.status === 503; again++) {
    await sleep(100)
    retry = await m.submit(sell, key)
  }
  accepted(retry)

  // The order really is in the book.
  const { trades } = accepted(await m.submit(m.order('b', 'BUY', 10, 10_000_000_000)))
  assert.equal(trades.length, 1)
})
