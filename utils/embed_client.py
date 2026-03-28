import requests
import logging

class EmbeddingClient:
    def __init__(self, host="http://embedding-worker", port=8000):
        self.url = f"{host}:{port}"

    def get_fused_embedding(self, text, image_urls=None):
        """
        Unified embedding call to /embed.
        - image_urls=None or []  → text-only
        - image_urls=[...]       → multimodal
        Worker auto-detects based on image_urls presence.
        """
        payload = {"text": text}
        if image_urls and len(image_urls) > 0:
            payload["image_urls"] = image_urls

        try:
            response = requests.post(
                f"{self.url}/embed",
                json=payload,
                timeout=30
            )
            if response.status_code == 200:
                return response.json()['vector']
            elif response.status_code == 422:
                logging.error("Context Overflow — DLQ Triggered")
                return "NON_TRANSIENT_ERROR"
            else:
                logging.error(f"Embed worker returned {response.status_code}")
                return None
        except Exception as e:
            logging.error(f"Worker connection failed: {e}")
            return None