"""
Project Lazarus - Redundant Substrate Configuration
Centralized configuration with environment validation and type safety
"""
import os
import json
import logging
from dataclasses import dataclass, field
from typing import Optional, Dict, List
from enum import Enum
import firebase_admin
from firebase_admin import credentials, firestore
from pydantic import BaseModel, validator
from datetime import timedelta

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class NodeRole(str, Enum):
    PRIMARY = "primary"
    STANDBY = "standby"
    WITNESS = "witness"


class InstanceHealth(str, Enum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"
    UNKNOWN = "unknown"


@dataclass
class CloudConfig:
    """Cloud provider configuration"""
    provider: str
    region: str
    instance_type: str
    ssh_key_path: str = "~/.ssh/id_rsa"
    max_cost_per_month: float = 0.0
    
    def validate(self) -> bool:
        """Validate cloud configuration"""
        valid_providers = ["oracle", "aws", "gcp", "digitalocean"]
        if self.provider not in valid_providers:
            logger.error(f"Invalid provider: {self.provider}")
            return False
        return True


class LazarusConfig(BaseModel):
    """Main configuration with Pydantic validation"""
    
    # Node identification
    node_id: str
    role: NodeRole
    public_ip: Optional[str] = None
    
    # Firebase/Firestore configuration
    firebase_credentials_path: str = "firebase_credentials.json"
    firestore_collection_prefix: str = "lazarus_"
    
    # Consensus settings
    lease_duration_seconds: int = 30
    health_check_interval: int = 10
    quorum_size: int = 3
    
    # Database synchronization
    db_type: str = "postgresql"  # or "mysql"
    db_connection_string: str = ""
    wal_batch_size: int = 100
    
    # File synchronization
    sync_directories: List[str] = field(default_factory=lambda: [
        "/var/lib/lazarus",
        "/etc/lazarus"
    ])
    file_sync_interval: int = 60
    
    # Cloud configurations
    primary_cloud: Optional[CloudConfig] = None
    standby_cloud: Optional[CloudConfig] = None
    witness_cloud: Optional[CloudConfig] = None
    
    # Monitoring
    enable_prometheus: bool = True
    metrics_port: int = 9090
    
    class Config:
        use_enum_values = True
    
    @validator('quorum_size')
    def validate_quorum_size(cls, v):
        if v < 2:
            raise ValueError('Quorum size must be at least 2')
        return v
    
    @validator('db_connection_string')
    def validate_db_connection(cls, v, values):
        if values.get('role') in [NodeRole.PRIMARY, NodeRole.STANDBY]:
            if not v:
                raise ValueError('Database connection string required for primary/standby nodes')
        return v


def load_config(config_path: Optional[str] = None) -> LazarusConfig:
    """Load configuration from file or environment"""
    
    # Default config path
    if not config_path:
        config_path = os.getenv('LAZARUS_CONFIG_PATH', '/etc/lazarus/config.json')
    
    config_dict = {}
    
    # Try to load from file
    if os.path.exists(config_path):
        try:
            with open(config_path, 'r') as f:
                config_dict = json.load(f)
            logger.info(f"Loaded config from {config_path}")
        except (json.JSONDecodeError, IOError) as e:
            logger.warning(f"Failed to load config file: {e}")
    
    # Override with environment variables
    env_mappings = {
        'LAZARUS_NODE_ID': 'node_id',
        'LAZARUS_ROLE': 'role',
        'LAZARUS_FIREBASE_CREDS': 'firebase_credentials_path',
    }
    
    for env_var, config_key in env_mappings.items():
        if env_var in os.environ:
            config_dict[config_key] = os.environ[env_var]
    
    # Set default node_id if not provided
    if 'node_id' not in config_dict:
        import socket
        config_dict['node_id'] = socket.gethostname()
    
    try:
        config = LazarusConfig(**config_dict)
        logger.info(f"Configuration loaded for node: {config.node_id} ({config.role})")
        return config
    except Exception as e:
        logger.error(f"Configuration validation failed: {e}")
        raise


# Singleton configuration instance
_config_instance: Optional[LazarusConfig] = None


def get_config() -> LazarusConfig:
    """Get or initialize configuration singleton"""
    global _config_instance
    if _config_instance is None:
        _config_instance = load_config()
    return _config_instance