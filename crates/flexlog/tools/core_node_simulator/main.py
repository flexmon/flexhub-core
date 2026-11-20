"""
Chaos Canary — Synchronized Cross-Zone Failure Generator (V9)

Design principles:
  - 20 distinct scenarios.
  - 5 scenarios are 1->N cross-zone correlated.
  - 5 scenarios reoccur for several minutes to generate ongoing regional aggregation.
  - Strict 40-host inventory shared with the forwarder-agent.
"""

import time
import json
import random
import logging
import sys
import datetime
import os
import socket
from prometheus_client import start_http_server, Gauge

logging.basicConfig(level=logging.INFO, format="%(message)s")

hostname = socket.gethostname().lower()
# Ensure REGION is strictly determined from the deployment env var first
env_cluster = os.environ.get("CLUSTER_NAME", "")
if os.environ.get("REGION"):
    REGION = os.environ.get("REGION").upper()
    PEER_REGION = "PPN" if REGION == "CN" else "CN"
elif "sso" in hostname or "ppn" in env_cluster or "sso" in env_cluster:
    REGION = "PPN"
    PEER_REGION = "CN"
else:
    REGION = "CN"
    PEER_REGION = "PPN"

# ═══════════════════════════════════════════════════════════
# Strict Inventory List (40 hosts)
# ═══════════════════════════════════════════════════════════
NET_HOSTS = [
        "ingress-router-01", "ingress-router-02", "core-router-01", "core-router-02",
        "edge-router-01", "edge-router-02", "spine-sw-01", "spine-sw-02",
        "leaf-sw-01", "leaf-sw-02", "leaf-sw-03", "leaf-sw-04",
        "switch-a", "switch-b", "switch-c", "switch-d",
        "vpn-router-01", "vpn-router-02", "fw-ext-01", "fw-ext-02",
        "nat-gw-01", "nat-gw-02", "dns-primary-01", "dns-secondary-01",
        "ntp-server-01", "ntp-server-02", "sdwan-hub-alpha", "sdwan-hub-beta", "sdwan-hub-gamma",
        "zero-trust-proxy-01", "zero-trust-proxy-02", "ixp-transit-01", "ixp-transit-02"
    ]

APP_HOSTS = [
        "api-gateway-01", "api-gateway-02", "auth-service-01", "auth-service-02",
        "web-portal-01", "web-portal-02", "payment-api-01", "payment-api-02",
        "inventory-api-01", "inventory-api-02", "redis-cluster-01", "redis-cluster-02",
        "db-writer-01", "db-reader-01", "db-reader-02", "kafka-broker-01",
        "kafka-broker-02", "kafka-broker-03", "storage-gw-01", "storage-gw-02",
        "storefront-spa-edge", "graphql-federation-layer", "warehouse-ops-portal", "stripe-webhook-handler",
        "cockroach-kv-store", "aurora-spanner-primary", "aurora-spanner-replica",
        "compliance-audit-engine", "fraud-detection-worker", "istio-ingress-mesh",
        "okta-sync-daemon", "rbac-controller-pod"
    ]

ALL_HOSTS = NET_HOSTS + APP_HOSTS

def rand_routes(): return random.randint(500, 2500)

def format_log(host: str, sev: int, msg: str) -> str:
    jitter_sec = random.uniform(0, 2)
    ts = (datetime.datetime.utcnow() + datetime.timedelta(seconds=jitter_sec)).isoformat() + "Z"
    level_str = {1: "emergency", 2: "critical", 3: "error", 4: "info"}.get(sev, "info")
    out = {"time": ts, "level": level_str, "host": host, "msg": msg}
    return json.dumps(out) + "\n"

# ═══════════════════════════════════════════════════════════
# 20 Chaos Scenarios
# 5 are 1->N
# 5 have duration_secs > 0 for ongoing aggregation
# ═══════════════════════════════════════════════════════════
SCENARIOS = [
    {
        "name": "Auth Service LDAP Partition (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "api-gateway-02",
                "service": "envoy",
                "severity": 1,
                "message": "FATAL: LDAP backend connection timeout, unable to reach Active Directory"
            },
            "PPN": {
                "host": "api-gateway-01",
                "service": "envoy",
                "severity": 1,
                "message": "FATAL: LDAP backend connection timeout, unable to reach Active Directory"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "auth-service-02",
                    "service": "java",
                    "severity": 3,
                    "message": "CRITICAL: User authentication failed, downstream LDAP unreachable"
                },
                {
                    "host": "web-portal-02",
                    "service": "nodejs",
                    "severity": 2,
                    "message": "ERROR: Failed to issue JWT token, auth backend timeout"
                },
                {
                    "host": "payment-api-02",
                    "service": "java",
                    "severity": 3,
                    "message": "ERROR: POST /login failed with 503 Service Unavailable"
                }
            ],
            "PPN": [
                {
                    "host": "auth-service-01",
                    "service": "java",
                    "severity": 3,
                    "message": "CRITICAL: User authentication failed, downstream LDAP unreachable"
                },
                {
                    "host": "payment-api-01",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: Failed to issue JWT token, auth backend timeout"
                },
                {
                    "host": "storefront-spa-edge",
                    "service": "nodejs",
                    "severity": 3,
                    "message": "ERROR: POST /login failed with 503 Service Unavailable"
                }
            ]
        }
    },
    {
        "name": "Core Router BGP Withdrawal (Network)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "core-router-01",
                "service": "routing",
                "severity": 1,
                "message": "FATAL: BGP route advertisement withdrawn for prefix 10.0.0.0/8"
            },
            "PPN": {
                "host": "core-router-02",
                "service": "routing",
                "severity": 1,
                "message": "FATAL: BGP route advertisement withdrawn for prefix 10.0.0.0/8"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "ingress-router-01",
                    "service": "routing",
                    "severity": 3,
                    "message": "CRITICAL: No route to host for downstream core interface"
                },
                {
                    "host": "switch-a",
                    "service": "switch",
                    "severity": 2,
                    "message": "ERROR: Network unreachable for subnet 10.0.x.x"
                },
                {
                    "host": "switch-c",
                    "service": "switch",
                    "severity": 3,
                    "message": "ERROR: BGP peering session dropped"
                }
            ],
            "PPN": [
                {
                    "host": "ingress-router-02",
                    "service": "routing",
                    "severity": 3,
                    "message": "CRITICAL: No route to host for downstream core interface"
                },
                {
                    "host": "switch-b",
                    "service": "switch",
                    "severity": 2,
                    "message": "ERROR: Network unreachable for subnet 10.0.x.x"
                },
                {
                    "host": "switch-d",
                    "service": "switch",
                    "severity": 3,
                    "message": "ERROR: BGP peering session dropped"
                }
            ]
        }
    },
    {
        "name": "Payment Gateway SSL Expiration (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "api-gw-a",
                "service": "envoy",
                "severity": 1,
                "message": "FATAL: SSL Certificate expired for upstream payment processor"
            },
            "PPN": {
                "host": "db-writer-01",
                "service": "postgres",
                "severity": 1,
                "message": "FATAL: SSL Certificate expired for upstream payment processor"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "web-portal-a",
                    "service": "nodejs",
                    "severity": 3,
                    "message": "CRITICAL: Upstream payment API certificate validation failed"
                },
                {
                    "host": "auth-svc-a",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: Payment gateway handshake failed (sslv3 alert bad certificate)"
                }
            ],
            "PPN": [
                {
                    "host": "db-reader-01",
                    "service": "postgres",
                    "severity": 3,
                    "message": "CRITICAL: Upstream payment API certificate validation failed"
                },
                {
                    "host": "storage-gw-01",
                    "service": "storage",
                    "severity": 2,
                    "message": "ERROR: Payment gateway handshake failed (sslv3 alert bad certificate)"
                },
                {
                    "host": "graphql-federation-layer",
                    "service": "go",
                    "severity": 3,
                    "message": "ERROR: POST /checkout/charge failed with 502 Bad Gateway"
                }
            ]
        }
    },
    {
        "name": "Spine Switch TCAM Exhaustion (Network)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "spine-sw-a",
                "service": "switch",
                "severity": 1,
                "message": "FATAL: TCAM table full, hardware forwarding disabled"
            },
            "PPN": {
                "host": "spine-sw-01",
                "service": "switch",
                "severity": 1,
                "message": "FATAL: TCAM table full, hardware forwarding disabled"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "leaf-sw-a1",
                    "service": "switch",
                    "severity": 3,
                    "message": "CRITICAL: Packet drops increasing, TCAM utilization 100%"
                },
                {
                    "host": "edge-router-a",
                    "service": "routing",
                    "severity": 2,
                    "message": "ERROR: Software forwarding path overloaded"
                }
            ],
            "PPN": [
                {
                    "host": "leaf-sw-01",
                    "service": "switch",
                    "severity": 3,
                    "message": "CRITICAL: Packet drops increasing, TCAM utilization 100%"
                },
                {
                    "host": "leaf-sw-02",
                    "service": "switch",
                    "severity": 2,
                    "message": "ERROR: Software forwarding path overloaded"
                },
                {
                    "host": "edge-router-01",
                    "service": "routing",
                    "severity": 3,
                    "message": "ERROR: Hardware flow insertion failed"
                }
            ]
        }
    },
    {
        "name": "Web Portal OOM Killer (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "api-gw-b",
                "service": "envoy",
                "severity": 1,
                "message": "FATAL: OutOfMemoryError: Java heap space during catalog indexing"
            },
            "PPN": {
                "host": "kafka-broker-01",
                "service": "kafka",
                "severity": 1,
                "message": "FATAL: OutOfMemoryError: Java heap space during catalog indexing"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "web-portal-b",
                    "service": "nodejs",
                    "severity": 3,
                    "message": "CRITICAL: Readiness probe failed: endpoint /healthz returned 500"
                },
                {
                    "host": "auth-svc-b",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: Container memory limit exceeded, initiating heap dump"
                }
            ],
            "PPN": [
                {
                    "host": "kafka-broker-02",
                    "service": "kafka",
                    "severity": 3,
                    "message": "CRITICAL: Readiness probe failed: endpoint /healthz returned 500"
                },
                {
                    "host": "warehouse-ops-portal",
                    "service": "nodejs",
                    "severity": 2,
                    "message": "ERROR: Container memory limit exceeded, initiating heap dump"
                },
                {
                    "host": "inventory-api-01",
                    "service": "go",
                    "severity": 3,
                    "message": "ERROR: GC overhead limit exceeded on catalog service"
                }
            ]
        }
    },
    {
        "name": "Edge Router Optical Fiber Cut (Network)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "spine-sw-b",
                "service": "switch",
                "severity": 1,
                "message": "FATAL: Optical signal loss on Wan-0/1 (Rx power -40.0 dBm)"
            },
            "PPN": {
                "host": "spine-sw-02",
                "service": "switch",
                "severity": 1,
                "message": "FATAL: Optical signal loss on Wan-0/1 (Rx power -40.0 dBm)"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "leaf-sw-b1",
                    "service": "switch",
                    "severity": 3,
                    "message": "CRITICAL: BFD peer down event received for WAN link"
                },
                {
                    "host": "edge-router-b",
                    "service": "routing",
                    "severity": 2,
                    "message": "ERROR: Line protocol on interface TenGigE0/0/0 changed to down"
                }
            ],
            "PPN": [
                {
                    "host": "leaf-sw-03",
                    "service": "switch",
                    "severity": 3,
                    "message": "CRITICAL: BFD peer down event received for WAN link"
                },
                {
                    "host": "leaf-sw-04",
                    "service": "switch",
                    "severity": 2,
                    "message": "ERROR: Line protocol on interface TenGigE0/0/0 changed to down"
                },
                {
                    "host": "edge-router-02",
                    "service": "routing",
                    "severity": 3,
                    "message": "ERROR: ECMP group degraded, removing broken path"
                }
            ]
        }
    },
    {
        "name": "Redis Split-Brain Detected (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "api-gw-c",
                "service": "envoy",
                "severity": 1,
                "message": "FATAL: Split-brain detected in Redis cluster, refusing to accept writes"
            },
            "PPN": {
                "host": "redis-cluster-01",
                "service": "redis",
                "severity": 1,
                "message": "FATAL: Split-brain detected in Redis cluster, refusing to accept writes"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "web-portal-c",
                    "service": "nodejs",
                    "severity": 3,
                    "message": "CRITICAL: Session cache write rejected: CLUSTERDOWN"
                },
                {
                    "host": "auth-svc-c",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: Unhandled promise rejection: RedisTimeout on cache set"
                }
            ],
            "PPN": [
                {
                    "host": "stripe-webhook-handler",
                    "service": "java",
                    "severity": 3,
                    "message": "CRITICAL: Session cache write rejected: CLUSTERDOWN"
                },
                {
                    "host": "web-portal-01",
                    "service": "nodejs",
                    "severity": 2,
                    "message": "ERROR: Unhandled promise rejection: RedisTimeout on cache set"
                }
            ]
        }
    },
    {
        "name": "Leaf Switch CPU Spikes (Network)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "spine-sw-c",
                "service": "switch",
                "severity": 1,
                "message": "FATAL: Dataplane processor crashed due to parity error"
            },
            "PPN": {
                "host": "vpn-router-02",
                "service": "ipsec",
                "severity": 1,
                "message": "FATAL: Dataplane processor crashed due to parity error"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "leaf-sw-c1",
                    "service": "switch",
                    "severity": 3,
                    "message": "CRITICAL: CPU utilization sustained at 99% for 5 minutes"
                },
                {
                    "host": "edge-router-c",
                    "service": "routing",
                    "severity": 2,
                    "message": "ERROR: Queue tail drops increasing on QoS class 3 due to slow processing"
                }
            ],
            "PPN": [
                {
                    "host": "fw-ext-02",
                    "service": "firewall",
                    "severity": 3,
                    "message": "CRITICAL: CPU utilization sustained at 99% for 5 minutes"
                },
                {
                    "host": "nat-gw-02",
                    "service": "nat",
                    "severity": 2,
                    "message": "ERROR: Queue tail drops increasing on QoS class 3 due to slow processing"
                }
            ]
        }
    },
    {
        "name": "Database Connection Pool Exhaustion (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "cockroach-kv-store",
                "service": "postgres",
                "severity": 1,
                "message": "FATAL: Connection pool exhausted, maximum connections reached"
            },
            "PPN": {
                "host": "kafka-broker-03",
                "service": "kafka",
                "severity": 1,
                "message": "FATAL: Connection pool exhausted, maximum connections reached"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "db-reader-b",
                    "service": "postgres",
                    "severity": 3,
                    "message": "CRITICAL: Cannot acquire database connection within timeout"
                },
                {
                    "host": "db-reader-c",
                    "service": "postgres",
                    "severity": 2,
                    "message": "ERROR: HikariCP connection timeout for db-reader"
                }
            ],
            "PPN": [
                {
                    "host": "db-reader-02",
                    "service": "postgres",
                    "severity": 3,
                    "message": "CRITICAL: Cannot acquire database connection within timeout"
                },
                {
                    "host": "storage-gw-02",
                    "service": "storage",
                    "severity": 2,
                    "message": "ERROR: HikariCP connection timeout for db-reader"
                }
            ]
        }
    },
    {
        "name": "VPN IPSec Crypto Mismatch (Network)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "vpn-router-01",
                "service": "ipsec",
                "severity": 1,
                "message": "FATAL: IKE phase 1 negotiation failed (crypto mismatch)"
            },
            "PPN": {
                "host": "dns-primary-01",
                "service": "bind9",
                "severity": 1,
                "message": "FATAL: IKE phase 1 negotiation failed (crypto mismatch)"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "fw-ext-01",
                    "service": "firewall",
                    "severity": 3,
                    "message": "CRITICAL: Dropping unencrypted traffic bound for VPN tunnel"
                },
                {
                    "host": "nat-gw-01",
                    "service": "nat",
                    "severity": 2,
                    "message": "ERROR: IPSec SA proposal rejected by peer"
                }
            ],
            "PPN": [
                {
                    "host": "dns-secondary-01",
                    "service": "bind9",
                    "severity": 3,
                    "message": "CRITICAL: Dropping unencrypted traffic bound for VPN tunnel"
                },
                {
                    "host": "ntp-server-01",
                    "service": "ntp",
                    "severity": 2,
                    "message": "ERROR: IPSec SA proposal rejected by peer"
                },
                {
                    "host": "ntp-server-02",
                    "service": "ntp",
                    "severity": 3,
                    "message": "ERROR: Tunnel interface state changed to down"
                }
            ]
        }
    }
,
    {
        "name": "Shared Postgres Instability (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "aurora-spanner-primary",
                "service": "postgres",
                "severity": 1,
                "message": "FATAL: shared memory segment corruption detected on primary volume"
            },
            "PPN": {
                "host": "aurora-spanner-replica",
                "service": "postgres",
                "severity": 1,
                "message": "FATAL: replication stream disconnected, WAL sender timeout"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "db-writer-01",
                    "service": "postgres",
                    "severity": 3,
                    "message": "CRITICAL: Unable to persist transaction log to disk"
                },
                {
                    "host": "graphql-federation-layer",
                    "service": "go",
                    "severity": 2,
                    "message": "ERROR: Order creation failed, pq: read-only transaction"
                }
            ],
            "PPN": [
                {
                    "host": "compliance-audit-engine",
                    "service": "java",
                    "severity": 3,
                    "message": "CRITICAL: Assurance audit failed, downstream postgres timeout"
                },
                {
                    "host": "fraud-detection-worker",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: Stale data detected in read-replica view"
                },
                {
                    "host": "inventory-api-02",
                    "service": "go",
                    "severity": 3,
                    "message": "ERROR: Product sync job aborted, db connection reset by peer"
                }
            ]
        }
    },
    {
        "name": "IAM Rule Revocation Breakage (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "okta-sync-daemon",
                "service": "iam",
                "severity": 1,
                "message": "FATAL: Policy sync dropped managed roles: 'GatewayServiceAccount' revoked"
            },
            "PPN": {
                "host": "rbac-controller-pod",
                "service": "iam",
                "severity": 1,
                "message": "FATAL: Applied malformed IAM manifest resulting in broad permission loss"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "istio-ingress-mesh",
                    "service": "envoy",
                    "severity": 3,
                    "message": "CRITICAL: HTTP 403 Forbidden when calling downstream auth-service"
                },
                {
                    "host": "payment-api-01",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: AWS KMS decrypt failed: AccessDeniedException"
                }
            ],
            "PPN": [
                {
                    "host": "istio-ingress-mesh",
                    "service": "envoy",
                    "severity": 3,
                    "message": "CRITICAL: HTTP 403 Forbidden when calling downstream auth-service"
                },
                {
                    "host": "compliance-audit-engine",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: S3 PutObject failed: AccessDenied for current role"
                },
                {
                    "host": "web-portal-01",
                    "service": "nodejs",
                    "severity": 3,
                    "message": "ERROR: Internal auth token validation failed, no permission to read keys"
                }
            ]
        }
    },
    {
        "name": "Network Security Rule Drop (Network)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "zero-trust-proxy-01",
                "service": "firewall",
                "severity": 1,
                "message": "FATAL: Applying strict ingress deny-all rule to inter-region VPN subnet"
            },
            "PPN": {
                "host": "zero-trust-proxy-02",
                "service": "firewall",
                "severity": 1,
                "message": "FATAL: Synced strict ingress deny-all rule to inter-region VPN subnet"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "fw-ext-01",
                    "service": "firewall",
                    "severity": 3,
                    "message": "CRITICAL: Implicit deny dropping outbound packets to 10.50.0.0/16"
                },
                {
                    "host": "api-gateway-01",
                    "service": "envoy",
                    "severity": 2,
                    "message": "ERROR: Upstream health check failed for PPN-1 region endpoints"
                }
            ],
            "PPN": [
                {
                    "host": "vpn-router-01",
                    "service": "ipsec",
                    "severity": 3,
                    "message": "CRITICAL: Encapsulated traffic silently dropped at firewall"
                },
                {
                    "host": "graphql-federation-layer",
                    "service": "go",
                    "severity": 2,
                    "message": "ERROR: RPC call to CN-1 inventory-api timed out after 30s"
                },
                {
                    "host": "kafka-broker-01",
                    "service": "kafka",
                    "severity": 3,
                    "message": "ERROR: Replica fetcher thread blocked, connection to CN-1 broker dead"
                }
            ]
        }
    },
    {
        "name": "ARP Broadcast Storm (Network)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "sdwan-hub-alpha",
                "service": "switch",
                "severity": 1,
                "message": "FATAL: Broadcast storm detected, ARP cache thrashing at 50,000 pps"
            },
            "PPN": {
                "host": "sdwan-hub-beta",
                "service": "switch",
                "severity": 1,
                "message": "FATAL: MAC address flap detected, ARP storm saturating control plane"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "leaf-sw-01",
                    "service": "switch",
                    "severity": 3,
                    "message": "CRITICAL: High CPU interrupt rate due to excessive ARP requests"
                },
                {
                    "host": "core-router-01",
                    "service": "routing",
                    "severity": 2,
                    "message": "ERROR: ARP resolution failing for directly connected hosts (latency spike)"
                }
            ],
            "PPN": [
                {
                    "host": "sdwan-hub-gamma",
                    "service": "switch",
                    "severity": 3,
                    "message": "CRITICAL: Control plane policing dropping legitimate routing protocols"
                },
                {
                    "host": "edge-router-01",
                    "service": "routing",
                    "severity": 2,
                    "message": "ERROR: BGP keepalives delayed due to ARP queue congestion"
                },
                {
                    "host": "leaf-sw-03",
                    "service": "switch",
                    "severity": 3,
                    "message": "ERROR: Port channel degraded, intermittent packet drops observed"
                }
            ]
        }
    },
    {
        "name": "DNS Zone Delegation Failure (Network)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "dns-primary-01",
                "service": "bind9",
                "severity": 1,
                "message": "FATAL: Zone delegation for internal.svc.local failed, missing NS records"
            },
            "PPN": {
                "host": "dns-secondary-01",
                "service": "bind9",
                "severity": 1,
                "message": "FATAL: Zone transfer rejected from primary, serving stale records"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "api-gateway-02",
                    "service": "envoy",
                    "severity": 3,
                    "message": "CRITICAL: DNS resolution failed for downstream service database.internal.svc.local"
                },
                {
                    "host": "auth-service-01",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: UnknownHostException when contacting IAM provider"
                }
            ],
            "PPN": [
                {
                    "host": "fraud-detection-worker",
                    "service": "java",
                    "severity": 3,
                    "message": "CRITICAL: Unable to resolve metrics collector endpoint"
                },
                {
                    "host": "web-portal-02",
                    "service": "nodejs",
                    "severity": 2,
                    "message": "ERROR: getaddrinfo ENOTFOUND for api.internal.svc.local"
                }
            ]
        }
    },
    {
        "name": "Storage SAN Array Controller Panic (Hardware)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "storage-gw-01",
                "service": "storage",
                "severity": 1,
                "message": "FATAL: SAN Array Controller A kernel panic, initiating failover"
            },
            "PPN": {
                "host": "storage-gw-02",
                "service": "storage",
                "severity": 1,
                "message": "FATAL: Mirror synchronization lost, degraded storage array performance"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "kafka-broker-02",
                    "service": "kafka",
                    "severity": 3,
                    "message": "CRITICAL: Disk IO latency spiked to >2000ms on log segment append"
                },
                {
                    "host": "db-writer-01",
                    "service": "postgres",
                    "severity": 2,
                    "message": "ERROR: Checkpoint sync taking longer than expected"
                }
            ],
            "PPN": [
                {
                    "host": "db-reader-02",
                    "service": "postgres",
                    "severity": 3,
                    "message": "CRITICAL: IO timeout reading from block volume"
                },
                {
                    "host": "redis-cluster-01",
                    "service": "redis",
                    "severity": 2,
                    "message": "ERROR: BGSAVE failed, disk write error"
                }
            ]
        }
    },
    {
        "name": "Global CDN Edge Cache Invalidation Bug (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "api-gateway-01",
                "service": "envoy",
                "severity": 1,
                "message": "FATAL: Global cache purge initiated incorrectly, 100% cache miss rate"
            },
            "PPN": {
                "host": "api-gateway-02",
                "service": "envoy",
                "severity": 1,
                "message": "FATAL: Downstream cache headers ignored, bypassing edge nodes entirely"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "storefront-spa-edge",
                    "service": "nodejs",
                    "severity": 3,
                    "message": "CRITICAL: Asset load times exceeded 10s SLA due to origin pull"
                },
                {
                    "host": "inventory-api-01",
                    "service": "go",
                    "severity": 2,
                    "message": "ERROR: Thundering herd detected on product catalog endpoints"
                }
            ],
            "PPN": [
                {
                    "host": "web-portal-01",
                    "service": "nodejs",
                    "severity": 3,
                    "message": "CRITICAL: 504 Gateway Timeout while proxying static assets"
                },
                {
                    "host": "graphql-federation-layer",
                    "service": "go",
                    "severity": 2,
                    "message": "ERROR: Rate limit exceeded for unauthenticated read requests"
                }
            ]
        }
    },
    {
        "name": "Cross-Region BGP Route Flapping (Network)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "ixp-transit-01",
                "service": "routing",
                "severity": 1,
                "message": "FATAL: BGP session oscillating, route flap dampening applied to peer"
            },
            "PPN": {
                "host": "ixp-transit-02",
                "service": "routing",
                "severity": 1,
                "message": "FATAL: Received excessive BGP updates, entering dampening state"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "core-router-02",
                    "service": "routing",
                    "severity": 3,
                    "message": "CRITICAL: Next-hop unreachable for destination PPN network"
                },
                {
                    "host": "vpn-router-01",
                    "service": "ipsec",
                    "severity": 2,
                    "message": "ERROR: DPD triggered, peer unresponsive during route flap"
                }
            ],
            "PPN": [
                {
                    "host": "core-router-01",
                    "service": "routing",
                    "severity": 3,
                    "message": "CRITICAL: Next-hop unreachable for destination CN network"
                },
                {
                    "host": "edge-router-02",
                    "service": "routing",
                    "severity": 2,
                    "message": "ERROR: Traffic blackholing detected on alternate path"
                }
            ]
        }
    },
    {
        "name": "TLS Certificate Authority Trust Revocation (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "auth-service-02",
                "service": "java",
                "severity": 1,
                "message": "FATAL: Internal Root CA revoked, all mTLS handshakes failing"
            },
            "PPN": {
                "host": "compliance-audit-engine",
                "service": "java",
                "severity": 1,
                "message": "FATAL: Rejecting peer certificate: Issuer revoked by CRL"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "kafka-broker-03",
                    "service": "kafka",
                    "severity": 3,
                    "message": "CRITICAL: Producer connection rejected: SSLHandshakeException"
                },
                {
                    "host": "payment-api-02",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: Unable to verify client identity, rejecting request"
                }
            ],
            "PPN": [
                {
                    "host": "inventory-api-02",
                    "service": "go",
                    "severity": 3,
                    "message": "CRITICAL: x509: certificate signed by unknown or revoked authority"
                },
                {
                    "host": "db-writer-01",
                    "service": "postgres",
                    "severity": 2,
                    "message": "ERROR: SSL connection failed: certificate revoked"
                }
            ]
        }
    },
    {
        "name": "Message Queue Poison Pill Overload (App)",
        "duration_secs": 600,
        "spark": {
            "CN": {
                "host": "kafka-broker-01",
                "service": "kafka",
                "severity": 1,
                "message": "FATAL: Consumer group stuck on poison pill message, lag > 1M"
            },
            "PPN": {
                "host": "kafka-broker-02",
                "service": "kafka",
                "severity": 1,
                "message": "FATAL: Dead letter queue full, rejecting new poison pill messages"
            }
        },
        "symptoms": {
            "CN": [
                {
                    "host": "warehouse-ops-portal",
                    "service": "nodejs",
                    "severity": 3,
                    "message": "CRITICAL: Stock updates delayed by >5 minutes"
                },
                {
                    "host": "stripe-webhook-handler",
                    "service": "java",
                    "severity": 2,
                    "message": "ERROR: Transaction timeout waiting for async acknowledgment"
                }
            ],
            "PPN": [
                {
                    "host": "fraud-detection-worker",
                    "service": "java",
                    "severity": 3,
                    "message": "CRITICAL: Audit log ingestion stalled, consumer offset not advancing"
                },
                {
                    "host": "graphql-federation-layer",
                    "service": "go",
                    "severity": 2,
                    "message": "ERROR: Async event dispatch failed, queue backpressure applied"
                }
            ]
        }
    }]

# ═══════════════════════════════════════════════════════════
# Burst interval
# ═══════════════════════════════════════════════════════════
EPOCH_INTERVAL_SEC = 120  # 2 minutes per scenario to ensure massive overlap

TCP_RETRANS = Gauge('node_netstat_Tcp_RetransSegs', 'TCP Retransmits', ['host'])
for h in ALL_HOSTS:
    TCP_RETRANS.labels(host=h).set(0.0)

def set_metrics(scenario):
    if "metrics" in scenario:
        for metric_name, host_vals in scenario["metrics"].items():
            if metric_name == "node_netstat_Tcp_RetransSegs":
                for hv in host_vals:
                    TCP_RETRANS.labels(host=hv["host"]).set(hv["value"])

def reset_metrics():
    for h in ALL_HOSTS:
        TCP_RETRANS.labels(host=h).set(0.0)


def emit_nominal_baseline():
    """2-4 random hosts emit info-level heartbeats (these are ignored by RCA)."""
    active_hosts = random.sample(ALL_HOSTS, random.randint(2, 4))
    for h in active_hosts:
        msg = random.choice([
            "INFO: health check OK",
            "INFO: connection refreshed successfully",
            "INFO: memory GC completed",
            "INFO: routing table verified",
            "INFO: 200 OK handled gracefully"
        ])
        sys.stdout.write(format_log(h, 4, msg))
    sys.stdout.flush()

import threading

def fire_incident(scenario, is_spark=True):
    def run_cascade():
        # Fire spark for the CURRENT region only
        if is_spark:
            for reg, spark_data in scenario['spark'].items():
                if reg == REGION:
                    sys.stdout.write(format_log(spark_data['host'], spark_data['severity'], spark_data['message']))
            sys.stdout.flush()
            # The root cause takes time to propagate through the system
            time.sleep(random.uniform(4.0, 10.0))

        # Fire symptoms for the CURRENT region only
        if 'symptoms' in scenario:
            for reg, sym_data in scenario['symptoms'].items():
                if reg == REGION:
                    for sym in sym_data:
                        sys.stdout.write(format_log(sym['host'], sym['severity'], sym['message']))
                        sys.stdout.flush()
                        # Each downstream symptom cascades over a few seconds
                        time.sleep(random.uniform(2.0, 7.0))
        sys.stdout.flush()

    # Run in a background thread so we don't block the epoch cadence generator
    threading.Thread(target=run_cascade, daemon=True).start()

def spew():
    start_http_server(9100)
    logging.info("Started Synthetic Prometheus Exporter on :9100")

    logging.info("═" * 60)
    logging.info(f"Chaos Canary v9 — Complex Topology Generator")
    logging.info(f"  Detected Region:  {REGION}")
    logging.info(f"  Hostname:         {hostname}")
    logging.info(f"  Incident Cadence: {EPOCH_INTERVAL_SEC}s ({EPOCH_INTERVAL_SEC // 60} min)")
    logging.info(f"  Scenarios:        {len(SCENARIOS)}")
    logging.info("═" * 60)

    last_processed_epoch = -1
    active_scenarios = []

    while True:
        now = time.time()
        current_epoch = int(now / EPOCH_INTERVAL_SEC)

        # Baseline noise
        emit_nominal_baseline()

        # Fire incident at epoch boundary
        if current_epoch != last_processed_epoch:
            scenario_idx = current_epoch % len(SCENARIOS)
            new_scenario = SCENARIOS[scenario_idx]
            
            logging.info(f"🚀 [EPOCH {current_epoch}] Injecting: {new_scenario['name']}")
            
            duration = new_scenario.get("duration_secs", 0)
            if duration > 0:
                active_scenarios.append({
                    'scenario': new_scenario,
                    'end_time': now + duration
                })

            fire_incident(new_scenario, is_spark=True)
                
            last_processed_epoch = current_epoch

        # Clean up expired scenarios
        active_scenarios = [s for s in active_scenarios if now < s['end_time']]

        reset_metrics()
        for s in active_scenarios:
            set_metrics(s['scenario'])

        # Re-fire if ongoing (every few loops randomly)
        if len(active_scenarios) > 0 and random.random() < 0.2:
            for s in active_scenarios:
                logging.debug(f"Re-firing noise for ongoing scenario {s['scenario']['name']}")
                fire_incident(s['scenario'], is_spark=False)

        time.sleep(1.0)

if __name__ == "__main__":
    spew()
