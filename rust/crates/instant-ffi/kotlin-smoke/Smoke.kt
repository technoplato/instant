import com.instantdb.client.ffi.FfiConnectionEvent
import com.instantdb.client.ffi.FfiDurability
import com.instantdb.client.ffi.FfiException
import com.instantdb.client.ffi.FfiLogLine
import com.instantdb.client.ffi.FfiMutationState
import com.instantdb.client.ffi.FfiOpenOptions
import com.instantdb.client.ffi.FfiPageOrder
import com.instantdb.client.ffi.FfiSignals
import com.instantdb.client.ffi.FfiStore
import com.instantdb.client.ffi.FfiTransportMode
import com.instantdb.client.ffi.hostDrain
import com.instantdb.client.ffi.pullPatch
import java.nio.ByteBuffer

// The generated Kotlin bindings against the real library, on a JVM: a store opened with the host owning the socket,
// and every call a host makes before any connection. scripts/check_instant_kotlin_bindings.sh compiles and runs it.
fun main(args: Array<String>) {
    val signals = object : FfiSignals {
        override fun queryChanged(subscription: ULong) {}
        override fun connectionChanged() {}
        override fun connectionEvent(event: FfiConnectionEvent) {}
        override fun outboxChanged(unanswered: ULong) {}
        override fun mutationChanged(mutationId: String, state: FfiMutationState) {}
        override fun hostOpen(connection: ULong, uri: String, maxMessageSize: ULong) {}
        override fun hostWake() {}
        override fun said(line: FfiLogLine) {}
    }
    val store = FfiStore.open(
        FfiOpenOptions(
            appId = "00000000-0000-4000-8000-000000000001",
            // Never opened: the host owns the socket, and this host opens none.
            wsUri = "ws://127.0.0.1:9/runtime/session",
            sqlitePath = args[0],
            durability = FfiDurability.NORMAL,
            transport = FfiTransportMode.HOST_TRANSPORT,
            refreshDelta = true,
            emitWholeResult = false,
            refreshToken = null,
            runtimeThreads = 0u,
            reconnectBaseMs = 0u,
            reconnectMaxMs = 0u,
        ),
        signals,
    )
    check(store.pendingCount() == 0uL) { "pending ${store.pendingCount()}" }
    check(store.failedCount() == 0uL) { "failed ${store.failedCount()}" }
    check(store.quarantinedCount() == 0uL)
    // Refusals are paged from either end.
    check(store.failedPage(FfiPageOrder.NEWEST_FIRST, null, 20u).isEmpty())
    check(store.failedPage(FfiPageOrder.OLDEST_FIRST, null, 20u).isEmpty())
    // Nothing was brought across from another client's store.
    check(store.swiftMigration() == null)
    check(!store.connectionHealth().isOpen)

    val subscription = store.subscribe("{\"todos\":{}}")
    val buffer = ByteBuffer.allocateDirect(4096)
    val pulled = pullPatch(store, subscription, 0uL, 0uL, buffer)
    check(pulled == 0L) { "a query nobody answered has no patch, got $pulled" }
    check(hostDrain(store, buffer) == 0L) { "no connection was asked for, so the host has nothing to carry" }

    // A write before the client has the app's attributes is refused, and nothing is kept.
    val refused = try {
        store.transact("11111111-1111-4111-8111-111111111111", ByteBuffer.allocateDirect(0))
        "taken"
    } catch (error: FfiException) {
        error.javaClass.simpleName
    }
    check(refused != "taken") { "an empty write was taken" }
    check(store.pendingCount() == 0uL)
    store.unsubscribe(subscription)
    store.flush()

    val crossed = store.telemetry()
    check(crossed.crossings > 0uL)
    // Rust's `close` is `closeStore` here: a Kotlin object's own `close()` only gives the handle back.
    store.closeStore()
    val afterClose = try {
        store.subscribe("{\"todos\":{}}")
        "taken"
    } catch (error: FfiException) {
        error.javaClass.simpleName
    }
    check(afterClose == "Unavailable") { "a closed store answered a subscribe with $afterClose" }
    println("KOTLIN_SMOKE ok: crossings=${crossed.crossings} refusedEmptyWrite=$refused afterClose=$afterClose")
}
