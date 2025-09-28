"""
API client for external service communication
"""
import json
import logging
import requests
from typing import Dict, Any, Optional
from retry import retry
from luigi_batch_processor.config import APIConfig

logger = logging.getLogger(__name__)

class APIClient:
    """Handles API communication with external services"""
    
    def __init__(self):
        self.base_url = APIConfig.BASE_URL
        self.timeout = APIConfig.TIMEOUT
        self.headers = APIConfig.get_headers()
        self.session = requests.Session()
        self.session.headers.update(self.headers)
    
    @retry(tries=3, delay=2, backoff=2, logger=logger)
    def send_batch_data(self, data_payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Send batch data to external API
        Returns response with batch_id and estimated_delay
        """
        try:
            url = f"{self.base_url}/batch/submit"
            
            logger.info(f"Sending batch data to {url}")
            response = self.session.post(
                url,
                json=data_payload,
                timeout=self.timeout
            )
            
            response.raise_for_status()
            result = response.json()
            
            logger.info(f"Batch submission successful: {result.get('batch_id')}")
            return result
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to send batch data: {str(e)}")
            raise
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse API response: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error in send_batch_data: {str(e)}")
            raise
    
    @retry(tries=3, delay=2, backoff=2, logger=logger)
    def fetch_batch_results(self, batch_id: str) -> Optional[Dict[str, Any]]:
        """
        Fetch batch processing results from external API
        Returns results with column updates for database
        """
        try:
            url = f"{self.base_url}/fetch"
            payload = {"batch_id": batch_id}
            
            logger.info(f"Fetching results for batch {batch_id}")
            response = self.session.post(
                url,
                json=payload,
                timeout=self.timeout
            )
            
            response.raise_for_status()
            result = response.json()
            
            logger.info(f"Successfully fetched results for batch {batch_id}")
            return result
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to fetch batch results for {batch_id}: {str(e)}")
            if hasattr(e, 'response') and e.response is not None:
                if e.response.status_code == 404:
                    logger.warning(f"Batch {batch_id} results not ready yet")
                    return None
                elif e.response.status_code == 202:
                    logger.info(f"Batch {batch_id} still processing")
                    return None
            raise
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse fetch response: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error in fetch_batch_results: {str(e)}")
            raise
    
    def check_api_health(self) -> bool:
        """Check if the API is healthy and responsive"""
        try:
            url = f"{self.base_url}/health"
            response = self.session.get(url, timeout=10)
            return response.status_code == 200
        except Exception as e:
            logger.error(f"API health check failed: {str(e)}")
            return False