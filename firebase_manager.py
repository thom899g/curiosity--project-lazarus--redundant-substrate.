"""
Firebase Firestore Manager for Quantum State Management
Handles consensus, lease locks, and state synchronization
"""
import asyncio
import logging
import time
import uuid
from datetime import datetime, timedelta
from typing import Dict, Optional, Any, List
from google.cloud import firestore
from google.cloud.firestore_v1.base_query import FieldFilter
import firebase_admin
from firebase_admin import credentials, firestore as admin_firestore

from lazarus_config import get_config, NodeRole, InstanceHealth

logger = logging.getLogger(__name__)


class FirebaseManager:
    """Manages Firebase Firestore operations for Lazarus system"""
    
    def __init__(self):
        self.config = get_config()
        self._client = None
        self._initialized = False
        
    def initialize(self) -> bool:
        """Initialize Firebase connection with retry logic"""
        max_retries = 3
        retry_delay = 2
        
        for attempt in range(max_retries):
            try:
                if not firebase_admin._apps:
                    cred_path = self.config.firebase_credentials_path
                    if not os.path.exists(cred_path):
                        logger.error(f"Firebase credentials not found at {cred_path}")
                        return False
                    
                    cred = credentials.Certificate(cred_path)
                    firebase_admin.initialize_app(cred)
                
                self._client = admin_firestore.client()
                
                # Test connection
                test_doc = self._client.collection('health_checks').document('test')
                test_doc.set({'test': True}, merge=True)
                test_doc.delete()
                
                self._initialized = True
                logger.info("Firebase Firestore initialized successfully")
                return True
                
            except Exception as e:
                logger.warning(f"Firebase initialization attempt {attempt + 1} failed: {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay * (attempt + 1))
                else:
                    logger.error(f"Failed to initialize Firebase after {max_retries} attempts")
                    return False
    
    @property
    def client(self) -> firestore.Client:
        """Get Firestore client with lazy initialization"""
        if not self._initialized:
            if not self.initialize():
                raise ConnectionError("Firebase not initialized")
        return self._client
    
    def get_lease_collection(self):
        """Get lease collection reference"""
        return self.client.collection(f"{self.config.firestore_collection_prefix}leases")
    
    def get_health_collection(self):
        """Get health collection reference"""
        return self.client.collection(f"{self.config.firestore_collection_prefix}health")
    
    def get_wal_collection(self):
        """Get WAL collection reference"""
        return self.client.collection(f"{self.config.firestore_collection_prefix}wal")
    
    def get_file_sync_collection(self):
        """Get file sync collection reference"""
        return self.client.collection(f"{self.config.firestore_collection_prefix}files")
    
    async def acquire_lease(self, node_id: str, role: NodeRole) -> Optional[str]:
        """
        Attempt to acquire a lease lock for this node
        Returns lease_id if successful, None otherwise
        """
        try:
            lease_col = self.get_lease_collection()
            lease_doc = lease_col.document('active')
            
            # Use transaction for atomic lease acquisition
            @firestore.transactional
            def acquire_in_transaction(transaction, current_time):
                snapshot = lease_doc.get(transaction=transaction)
                
                if snapshot.exists:
                    lease_data = snapshot.to_dict()
                    lease_expiry = lease_data.get('expires_at')
                    
                    # Check if lease is expired
                    if lease_expiry and lease_expiry.timestamp() > current_time:
                        # Lease still valid, check if we can takeover (if primary is unhealthy)
                        if lease_data.get('node_id') != node_id:
                            health_doc = self.get_health_collection().document(lease_data['node_id'])
                            health_snapshot = health_doc.get(transaction=transaction)
                            
                            if health_snapshot.exists:
                                health_data = health_snapshot.to_dict()
                                if health_data.get('status') == InstanceHealth.HEALTHY:
                                    return None  # Healthy primary still holds lease
                
                # Acquire or renew lease
                new_expiry = datetime.utcnow() + timedelta(
                    seconds=self.config.lease_duration_seconds
                )
                new_lease_id = str(uuid.uuid4())
                
                transaction.set(lease_doc, {
                    'node_id': node_id,
                    'role': role.value,
                    'lease_id': new_lease_id,
                    'acquired_at': datetime.utcnow(),
                    'expires_at': new_expiry,
                    'last_renewed': datetime.utcnow()
                })
                
                return new_lease_id
            
            # Execute transaction
            transaction = self.client.transaction()
            current_time = datetime.utcnow().timestamp()
            lease_id = acquire_in_transaction(transaction, current_time)
            
            if lease_id:
                logger.info(f"Lease acquired for {node_id} ({role}): {lease_id}")
            else:
                logger.debug(f"Lease acquisition failed for {node_id}")
            
            return lease_id
            
        except Exception as e:
            logger.error(f"Error acquiring lease: {e}")
            return None
    
    async def renew_lease(self, node_id: str, lease_id: str) -> bool:
        """Renew an existing lease"""
        try:
            lease_col = self.get_lease_collection()
            lease_doc = lease_col.document('active')
            
            @firestore.transactional
            def renew_in_transaction(transaction):
                snapshot = lease_doc.get(transaction=transaction)
                
                if not snapshot.exists:
                    return False
                
                lease_data = snapshot.to_dict()
                
                # Verify we own this lease
                if lease_data.get('lease_id') != lease_id or lease_data.get('node_id') != node_id:
                    return False
                
                # Renew lease
                new_expiry = datetime.utcnow() + timedelta(
                    seconds=self.config.lease_duration_seconds
                )
                
                transaction.update(lease_doc, {
                    'expires_at': new_expiry,
                    'last_renewed': datetime.utcnow()
                })
                
                return True
            
            transaction = self.client.transaction()
            renewed = renew_in_transaction(transaction)
            
            if renewed:
                logger.debug(f"Lease renewed for {node_id}")
            
            return renewed
            
        except Exception as e:
            logger.error(f"Error renewing lease: {e}")
            return False
    
    async def update_health_status(
        self, 
        node_id: str, 
        status: InstanceHealth,
        metrics: Optional[Dict[str, Any]] = None
    ) -> bool:
        """Update health status for this node"""
        try:
            health_doc = self.get_health_collection().document(node_id)
            
            health_data = {
                'node_id': node_id,
                'status': status.value,
                'last_updated': datetime.utcnow(),
                'timestamp': datetime.utcnow().timestamp()
            }
            
            if metrics:
                health_data['metrics'] = metrics
            
            health_doc.set(health_data, merge=True)
            
            logger.debug(f"Health status updated for {node_id}: {status.value}")
            return True
            
        except Exception as e:
            logger.error(f"Error updating health status: {e}")
            return False
    
    async def get_system_health(self) -> Dict[str, Any]:
        """Get overall system health from quorum"""
        try:
            health_col = self.get_health_collection()
            
            # Get all health records from last 60 seconds
            cutoff = datetime.utcnow() - timedelta(seconds=60)
            query = health_col.where(
                filter=FieldFilter('last_updated', '>=', cutoff)
            )
            
            docs = query.stream()
            
            nodes = {}
            healthy_count = 0
            total_count = 0
            
            for doc in docs:
                data = doc.to_dict()
                node_id = data.get('node_id')
                status = data.get('status')
                
                nodes[node_id] = {
                    'status': status,
                    'last_updated': data.get('last_updated')
                }
                
                total_count += 1
                if status == InstanceHealth.HEALTHY.value:
                    healthy_count += 1
            
            # Determine system health based on quorum
            quorum_achieved = healthy_count >= self.config.quorum_size
            
            return {
                'nodes': nodes,
                'healthy_count': healthy_count,
                'total_count': total_count,
                'quorum_achieved': quorum_achieved,
                'quorum_size': self.config.quorum_size,
                'timestamp': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            logger.error(f"Error getting system health: {e}")
            return {
                'nodes': {},
                'healthy_count': 0,
                'total_count': 0,
                'quorum_achieved': False,
                'error': str(e)
            }
    
    async def stream_wal_entry(
        self,