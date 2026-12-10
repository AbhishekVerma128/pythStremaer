                log.warning("Retrying chunk %d after attempt %d: %s", offset, attempt + 1, exc)
                await asyncio.sleep(0.3 * (attempt + 1))
        raise IOError(f"Unable to fetch chunk at {offset}")

    async with stream_limit:
        active_streams += 1
        try:
            for _ in range(PARALLEL_WORKERS):
                if next_offset > end:
                    break
                pending[next_offset] = asyncio.create_task(read_chunk(next_offset))
                next_offset += CHUNK_SIZE
            while current_offset <= end:
                data = await pending.pop(current_offset)
                # Keep a fixed-size prefetch window; do not download the entire video.
                if next_offset <= end:
                    pending[next_offset] = asyncio.create_task(read_chunk(next_offset))
                    next_offset += CHUNK_SIZE
                left = max(0, start - current_offset)
                right = min(len(data), end - current_offset + 1)
                payload = data[left:right]
                if payload:
                    sent += len(payload)
                    sent_bytes += len(payload)
                    yield payload
                current_offset += CHUNK_SIZE
            if sent != end - start + 1:
                raise IOError(f"Truncated HTTP response: {sent} bytes sent")
        except asyncio.CancelledError:
            log.info("Playback stopped/seeking: %d/%d", channel_id, message_id)
            raise
        except Exception:
            log.exception("Telegram stream failed: %d/%d", channel_id, message_id)
            raise
        finally:
            for task in pending.values():
                task.cancel()
            if pending:
                await asyncio.gather(*pending.values(), return_exceptions=True)
            active_streams -= 1
            seconds = max(0.001, time.perf_counter() - begin)
            log.info("Stream %d/%d sent %.2f MiB in %.2fs (%.2f MiB/s)", channel_id, message_id, sent / 1048576, seconds, sent / 1048576 / seconds)


@app.get("/")
async def home():
    return {"service": "Fast Telegram MTProto video streaming", "status": "running"}


@app.get("/health")
async def health():
    connected = bool(telegram and telegram.is_connected())
    return JSONResponse(status_code=200 if connected else 503, content={
        "ok": connected,
        "active_streams": active_streams,
        "parallel_workers": PARALLEL_WORKERS,
        "max_dc_connections": MAX_DC_CONNECTIONS,
        "connections_by_dc": {str(dc): pool.connections for dc, pool in pools.items()},
        "metadata_cache_entries": len(cache),
        "app_bytes_sent_mib": round(sent_bytes / 1048576, 2),
    })


@app.api_route("/stream/{channel_id}/{message_id}", methods=["GET", "HEAD"])
async def stream(channel_id: int, message_id: int, request: Request):
    if telegram is None or not telegram.is_connected():
        raise HTTPException(status_code=503, detail="Telegram unavailable")
    try:
        info = await metadata(channel_id, message_id)
    except HTTPException:
        raise
    except Exception as exc:
        log.exception("Unable to fetch media metadata")
        raise HTTPException(status_code=502, detail="Telegram media lookup failed") from exc

    start, end = parse_range(request.headers.get("range"), info.size)
    length = end - start + 1
    partial = request.headers.get("range") is not None
    headers = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(length),
        "Cache-Control": "private, no-store",
        "X-Content-Type-Options": "nosniff",
        "X-Accel-Buffering": "no",
        "Content-Disposition": "inline",
    }
    if partial:
        headers["Content-Range"] = f"bytes {start}-{end}/{info.size}"
    if request.method == "HEAD":
        return Response(status_code=206 if partial else 200, headers=headers, media_type=info.mime)
    return StreamingResponse(
        stream_video(info, channel_id, message_id, start, end),
        status_code=206 if partial else 200,
        headers=headers,
        media_type=info.mime,
    )


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host=HOST, port=PORT, workers=1)
