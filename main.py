import os
import logging
from typing import Optional
import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse, RedirectResponse
from fastapi.middleware.cors import CORSMiddleware
from telegram import Bot
from telegram.error import TelegramError
import uvicorn

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Initialize FastAPI app
app = FastAPI(
    title="Telegram File Streamer",
    description="Stream files from Telegram with Range header support",
    version="1.0.0"
)

# CORS Configuration - Allow all origins
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Range", "Accept-Ranges", "Content-Length", "Content-Type"]
)

# Environment variables
BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise ValueError("BOT_TOKEN environment variable is required")

# Initialize Telegram Bot
bot = Bot(token=BOT_TOKEN)


async def get_file_url(file_id: str) -> tuple[str, int]:
    """
    Get fresh download URL and file size from Telegram.
    Returns: (download_url, file_size)
    """
    try:
        file = await bot.get_file(file_id)
        file_url = file.file_path
        file_size = file.file_size or 0
        logger.info(f"Retrieved file URL for {file_id}: {file_url[:50]}... (size: {file_size})")
        return file_url, file_size
    except TelegramError as e:
        logger.error(f"Telegram error for file_id {file_id}: {str(e)}")
        raise HTTPException(status_code=404, detail=f"File not found: {str(e)}")
    except Exception as e:
        logger.error(f"Unexpected error for file_id {file_id}: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Internal server error: {str(e)}")


async def stream_file_with_range(
    url: str,
    range_header: Optional[str],
    file_size: int
):
    """
    Stream file from Telegram with Range header support.
    Yields chunks of data for streaming response.
    """
    headers = {}
    start = 0
    end = file_size - 1
    
    # Parse Range header if present
    if range_header:
        range_header = range_header.strip()
        if range_header.startswith("bytes="):
            range_value = range_header[6:]
            if "-" in range_value:
                parts = range_value.split("-")
                if parts[0]:
                    start = int(parts[0])
                if parts[1]:
                    end = int(parts[1])
                else:
                    end = file_size - 1
        
        headers["Range"] = f"bytes={start}-{end}"
        logger.info(f"Range request: {start}-{end}/{file_size}")
    
    async with httpx.AsyncClient(timeout=30.0) as client:
        async with client.stream("GET", url, headers=headers) as response:
            if response.status_code not in [200, 206]:
                logger.error(f"Failed to fetch file: {response.status_code}")
                raise HTTPException(status_code=response.status_code, detail="Failed to fetch file from Telegram")
            
            async for chunk in response.aiter_bytes(chunk_size=8192):
                yield chunk


@app.get("/")
async def root():
    """Health check endpoint"""
    return {
        "status": "online",
        "service": "Telegram File Streamer",
        "version": "1.0.0"
    }


@app.get("/stream/{file_id}")
async def stream_file(file_id: str, request: Request, redirect: bool = False):
    """
    Stream a file from Telegram with Range header support.
    
    Args:
        file_id: Telegram file ID
        redirect: If True, returns 302 redirect instead of proxying (default: False)
    
    Returns:
        StreamingResponse with partial content support (206) or RedirectResponse
    """
    logger.info(f"Stream request for file_id: {file_id}")
    
    # Get fresh Telegram file URL
    file_url, file_size = await get_file_url(file_id)
    
    # If redirect mode is enabled, return 302 redirect
    if redirect:
        logger.info(f"Redirecting to: {file_url}")
        return RedirectResponse(url=file_url, status_code=302)
    
    # Get Range header from request
    range_header = request.headers.get("Range")
    
    # Determine status code and content range
    status_code = 200
    response_headers = {
        "Accept-Ranges": "bytes",
        "Content-Type": "video/mp4",  # Default to video, can be made dynamic
    }
    
    if range_header:
        status_code = 206
        # Parse range
        start = 0
        end = file_size - 1
        
        if range_header.startswith("bytes="):
            range_value = range_header[6:]
            if "-" in range_value:
                parts = range_value.split("-")
                if parts[0]:
                    start = int(parts[0])
                if parts[1]:
                    end = int(parts[1])
                else:
                    end = file_size - 1
        
        content_length = end - start + 1
        response_headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
        response_headers["Content-Length"] = str(content_length)
        logger.info(f"Partial content: {start}-{end}/{file_size}")
    else:
        response_headers["Content-Length"] = str(file_size)
    
    # Stream the file
    return StreamingResponse(
        stream_file_with_range(file_url, range_header, file_size),
        status_code=status_code,
        headers=response_headers,
        media_type="video/mp4"
    )


@app.get("/health")
async def health_check():
    """Detailed health check endpoint"""
    try:
        # Test bot connection
        me = await bot.get_me()
        return {
            "status": "healthy",
            "bot_username": me.username,
            "bot_id": me.id
        }
    except Exception as e:
        logger.error(f"Health check failed: {str(e)}")
        return {
            "status": "unhealthy",
            "error": str(e)
        }


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8000))
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=port,
        log_level="info"
    )
