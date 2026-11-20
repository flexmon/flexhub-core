import os
import sys

try:
    from google import genai
    from google.auth import default, impersonated_credentials
except ImportError:
    print("Please ensure google-genai and google-auth are installed.")
    sys.exit(1)

def test_vertex_impersonation():
    # Force Vertex AI backend
    os.environ["GOOGLE_GENAI_USE_VERTEXAI"] = "1"
    os.environ["GOOGLE_CLOUD_LOCATION"] = "us-east4"
    
    target_sa = "flexstream-sa@my-gcp-project.iam.gserviceaccount.com"
    
    print("1. Acquiring baseline local credentials...")
    try:
        source_credentials, project = default()
        print(f"2. Exchanging tokens to impersonate: {target_sa}")
        
        # Craft impersonated credentials request
        creds = impersonated_credentials.Credentials(
            source_credentials=source_credentials,
            target_principal=target_sa,
            target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
            lifetime=500
        )
    except Exception as e:
        print(f"❌ Failed to setup impersonation. Ensure you have 'Service Account Token Creator' role: {e}")
        return

    print("3. Initializing unified google-genai Client with impersonated identity...")
    try:
        client = genai.Client(credentials=creds)
    except Exception as e:
        print(f"❌ Failed to initialize client. Ensure GCP credentials exist: {e}")
        return

    model_id = "gemini-2.5-flash"
    print(f"4. Requesting prediction from Vertex AI: {model_id}...")
    
    try:
        response = client.models.generate_content(
            model=model_id,
            contents="Hello! This is a structural impersonation test. Please respond with exactly one word: 'ACKNOWLEDGED'."
        )
        print("\n✅ SUCCESS! The flexstream-sa service account absolutely has Vertex AI permissions!")
        print(f"Response: {response.text.strip()}")
    except Exception as e:
        print("\n❌ FAILED. Impersonation succeeded, but Target SA likely lacks aiplatform.user.")
        print(f"Error Type: {type(e).__name__}")
        print(f"Error Message: {e}")

if __name__ == "__main__":
    test_vertex_impersonation()
