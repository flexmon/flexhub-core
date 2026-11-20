import unittest
from unittest.mock import patch, MagicMock
import polars as pl
import sys

sys.path.append("../agents")

# Mock modules before importing agent
sys.modules['pyflex'] = MagicMock()

with patch('google.cloud.storage.Client'):
    import autonomous_rca

class TestAutonomousRCA(unittest.TestCase):
    
    def test_anomalies_captured(self):
        """Test that ONLY severity 0, 1, 2, 3 are captured."""
        
        # Synthetic DataFrame with mixed severities
        df = pl.DataFrame({
            "host": ["node-1", "node-2", "node-3"],
            "severity": [1, 5, 2],  # Alert (1), Notice (5), Critical (2)
            "message": ["ALERT 1", "NOTICE 1", "CRITICAL 1"],
            "embedding": [[0.1]*768, [0.2]*768, [0.3]*768]
        })
        
        # Mock the dataset
        mock_ds = MagicMock()
        mock_ds.collect.return_value = df
        
        with patch.object(sys.modules['pyflex'], 'open', return_value=mock_ds):
            anomaly = autonomous_rca.check_anomalies(1234567890)
            
            self.assertIsNotNone(anomaly)
            self.assertEqual(anomaly["severity"], 1)
            self.assertEqual(anomaly["message"], "ALERT 1")

    def test_deduce_root_cause(self):
        """Test the natural language heuristic deductor engine."""
        df = pl.DataFrame({
            "timestamp_ns": [1000, 2000, 3000, 4000],
            "host": ["statpush-0", "statpush-0", "statpush-0", "nginx-1"],
            "severity": [2, 2, 2, 3],
            "message": [
                "CRITICAL: Failed to acquire lock",
                "CRITICAL: Failed to acquire lock",
                "CRITICAL: Failed to acquire lock",
                "ERROR: Upstream failure"
            ]
        })
        
        # Mock out genai specifically for the heuristic test to test the fallback logic
        autonomous_rca.genai = None
        
        result = autonomous_rca.deduce_root_cause({"severity": 2}, df)
        
        # Result is now a structured dict
        self.assertIsInstance(result, dict)
        self.assertIn("narrative", result)
        self.assertIn("profile", result)
        self.assertEqual(result["source"], "heuristic")
        
        # statpush-0 is 3 out of 4 (75.0%)
        self.assertIn("statpush-0", result["narrative"])
        self.assertIn("75.0%", result["narrative"])
        
        # Profile should contain frequency distribution
        self.assertIn("Error Frequency Distribution", result["profile"])
        self.assertIn("Temporal Cascade", result["profile"])

if __name__ == '__main__':
    unittest.main()
        

