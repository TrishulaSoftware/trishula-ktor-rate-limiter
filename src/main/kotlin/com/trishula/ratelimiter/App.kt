package com.trishula.ratelimiter

import io.ktor.http.*
import io.ktor.server.application.*
import io.ktor.server.cio.*
import io.ktor.server.engine.*
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

private class TokenBucket(private val capacity: Double, private val refillPerSec: Double) {
    private var tokens = capacity
    private var lastNs = System.nanoTime()

    @Synchronized
    fun tryConsume(): Boolean {
        val now = System.nanoTime()
        val elapsedSec = (now - lastNs) / 1_000_000_000.0
        tokens = minOf(capacity, tokens + elapsedSec * refillPerSec)
        lastNs = now
        return if (tokens >= 1.0) {
            tokens -= 1.0
            true
        } else {
            false
        }
    }
}

fun main() {
    val port = System.getenv("PORT")?.toIntOrNull() ?: 8080
    val capacity = System.getenv("BUCKET_CAPACITY")?.toDoubleOrNull() ?: 10.0
    val refill = System.getenv("REFILL_PER_SEC")?.toDoubleOrNull() ?: 2.0
    val buckets = ConcurrentHashMap<String, TokenBucket>()
    val allowed = AtomicLong(0)
    val rejected = AtomicLong(0)

    embeddedServer(CIO, port = port, host = "0.0.0.0") {
        routing {
            get("/health") {
                call.respondText("""{"status":"ok","service":"trishula-ktor-rate-limiter"}""", ContentType.Application.Json)
            }
            get("/metrics") {
                call.respondText(
                    """{"allowed":${allowed.get()},"rejected":${rejected.get()},"activeBuckets":${buckets.size}}""",
                    ContentType.Application.Json
                )
            }
            get("/check") {
                val key = call.request.queryParameters["key"] ?: "default"
                val bucket = buckets.computeIfAbsent(key) { TokenBucket(capacity, refill) }
                if (bucket.tryConsume()) {
                    allowed.incrementAndGet()
                    call.respondText("""{"allowed":true,"key":"$key"}""", ContentType.Application.Json, HttpStatusCode.OK)
                } else {
                    rejected.incrementAndGet()
                    call.respondText("""{"allowed":false,"key":"$key"}""", ContentType.Application.Json, HttpStatusCode.TooManyRequests)
                }
            }
        }
    }.start(wait = true)
}
