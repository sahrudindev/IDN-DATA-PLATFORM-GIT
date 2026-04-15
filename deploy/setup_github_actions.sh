#!/usr/bin/env bash
# =============================================================================
# IDN Financials Data Platform — One-Time GCP + GitHub Secrets Setup
# =============================================================================
# Run this script ONCE to:
#   1. Enable required GCP APIs
#   2. Create a dedicated Service Account (SA)
#   3. Grant SA the minimum required IAM roles
#   4. Generate SA JSON key
#   5. Create BigQuery datasets
#   6. Print GitHub Secrets setup instructions
#
# Prerequisites:
#   - gcloud CLI installed and authenticated (gcloud auth login)
#   - GitHub CLI installed and authenticated (gh auth login)
#   - You must be Owner or Editor on the GCP project
#
# Usage:
#   chmod +x deploy/setup_github_actions.sh
#   ./deploy/setup_github_actions.sh
# =============================================================================

set -euo pipefail

# ---------------------------------------------------------------------------
# Configuration (edit these before running)
# ---------------------------------------------------------------------------
GCP_PROJECT_ID="${GCP_PROJECT_ID:-your-gcp-project-id}"
GCP_REGION="asia-southeast2"
SA_NAME="idn-data-pipeline"
SA_DISPLAY_NAME="IDN Data Pipeline Service Account"
SA_EMAIL="${SA_NAME}@${GCP_PROJECT_ID}.iam.gserviceaccount.com"
KEY_FILE="sa-key-${GCP_PROJECT_ID}.json"

GA4_PROPERTY_ID="${GA4_PROPERTY_ID:-123456789}"
GSC_SITE_URL="${GSC_SITE_URL:-https://idnfinancials.com/}"
GITHUB_REPO="${GITHUB_REPO:-your-username/idn-data-platform-github}"

echo "============================================================"
echo " IDN Financials — GCP Setup Script"
echo " Project: ${GCP_PROJECT_ID}"
echo " Region:  ${GCP_REGION}"
echo "============================================================"
echo ""

# ---------------------------------------------------------------------------
# Step 1: Enable required GCP APIs
# ---------------------------------------------------------------------------
echo "📦 Step 1: Enabling GCP APIs..."

APIS=(
    "bigquery.googleapis.com"
    "analyticsdata.googleapis.com"
    "searchconsole.googleapis.com"
)

for api in "${APIS[@]}"; do
    echo "  Enabling ${api}..."
    gcloud services enable "${api}" --project="${GCP_PROJECT_ID}" --quiet
done

echo "✅ APIs enabled"
echo ""

# ---------------------------------------------------------------------------
# Step 2: Create Service Account
# ---------------------------------------------------------------------------
echo "👤 Step 2: Creating Service Account..."

if gcloud iam service-accounts describe "${SA_EMAIL}" \
    --project="${GCP_PROJECT_ID}" &>/dev/null; then
    echo "  Service Account already exists: ${SA_EMAIL}"
else
    gcloud iam service-accounts create "${SA_NAME}" \
        --display-name="${SA_DISPLAY_NAME}" \
        --project="${GCP_PROJECT_ID}"
    echo "  Created: ${SA_EMAIL}"
fi

echo "✅ Service Account ready"
echo ""

# ---------------------------------------------------------------------------
# Step 3: Grant IAM roles (least privilege)
# ---------------------------------------------------------------------------
echo "🔐 Step 3: Granting IAM roles..."

ROLES=(
    "roles/bigquery.dataEditor"
    "roles/bigquery.jobUser"
    "roles/bigquery.dataViewer"
)

for role in "${ROLES[@]}"; do
    echo "  Granting ${role}..."
    gcloud projects add-iam-policy-binding "${GCP_PROJECT_ID}" \
        --member="serviceAccount:${SA_EMAIL}" \
        --role="${role}" \
        --quiet \
        --condition=None
done

echo "✅ IAM roles granted"
echo ""

# ---------------------------------------------------------------------------
# Step 4: Generate SA JSON key
# ---------------------------------------------------------------------------
echo "🔑 Step 4: Generating SA JSON key..."

if [ -f "${KEY_FILE}" ]; then
    echo "  Key file already exists: ${KEY_FILE}"
    echo "  Delete it first if you want to regenerate"
else
    gcloud iam service-accounts keys create "${KEY_FILE}" \
        --iam-account="${SA_EMAIL}" \
        --project="${GCP_PROJECT_ID}"
    echo "  Key saved to: ${KEY_FILE}"
fi

echo "✅ SA key ready"
echo ""

# ---------------------------------------------------------------------------
# Step 5: Create BigQuery datasets
# ---------------------------------------------------------------------------
echo "📊 Step 5: Creating BigQuery datasets..."

DATASETS=("raw_ga4" "raw_gsc" "staging" "intermediate" "marts")

for dataset in "${DATASETS[@]}"; do
    echo "  Creating dataset: ${dataset}..."
    bq --location="${GCP_REGION}" mk \
        --dataset \
        --default_table_expiration 0 \
        --project_id="${GCP_PROJECT_ID}" \
        "${GCP_PROJECT_ID}:${dataset}" 2>/dev/null || \
        echo "    Dataset ${dataset} already exists"
done

echo "✅ BigQuery datasets ready"
echo ""

# ---------------------------------------------------------------------------
# Step 6: Set GitHub Secrets (requires gh CLI)
# ---------------------------------------------------------------------------
echo "🔒 Step 6: Setting GitHub Secrets..."

if command -v gh &>/dev/null; then
    echo "  Setting GCP_SERVICE_ACCOUNT_KEY..."
    gh secret set GCP_SERVICE_ACCOUNT_KEY \
        --repo="${GITHUB_REPO}" \
        --body="$(cat "${KEY_FILE}")"

    echo "  Setting BIGQUERY_PROJECT_ID..."
    gh secret set BIGQUERY_PROJECT_ID \
        --repo="${GITHUB_REPO}" \
        --body="${GCP_PROJECT_ID}"

    echo "  Setting GA4_PROPERTY_ID..."
    gh secret set GA4_PROPERTY_ID \
        --repo="${GITHUB_REPO}" \
        --body="${GA4_PROPERTY_ID}"

    echo "  Setting GSC_SITE_URL..."
    gh secret set GSC_SITE_URL \
        --repo="${GITHUB_REPO}" \
        --body="${GSC_SITE_URL}"

    echo ""
    echo "  ⚠️  You must set these secrets MANUALLY in GitHub:"
    echo "     - TELEGRAM_BOT_TOKEN  (from @BotFather)"
    echo "     - TELEGRAM_CHAT_ID    (from @userinfobot)"
    echo ""
    echo "✅ GitHub Secrets configured"
else
    echo "  ⚠️  GitHub CLI (gh) not found. Set secrets manually:"
    echo ""
    echo "  Go to: https://github.com/${GITHUB_REPO}/settings/secrets/actions"
    echo ""
    echo "  Required secrets:"
    echo "    GCP_SERVICE_ACCOUNT_KEY  = contents of ${KEY_FILE}"
    echo "    BIGQUERY_PROJECT_ID      = ${GCP_PROJECT_ID}"
    echo "    GA4_PROPERTY_ID          = ${GA4_PROPERTY_ID}"
    echo "    GSC_SITE_URL             = ${GSC_SITE_URL}"
    echo "    TELEGRAM_BOT_TOKEN       = (from @BotFather)"
    echo "    TELEGRAM_CHAT_ID         = (from @userinfobot)"
fi

echo ""

# ---------------------------------------------------------------------------
# Step 7: GA4 + GSC access reminder
# ---------------------------------------------------------------------------
echo "============================================================"
echo " 📋 MANUAL STEPS REQUIRED"
echo "============================================================"
echo ""
echo " 1. GA4 Access:"
echo "    Go to GA4 → Admin → Property → Property Access Management"
echo "    Add ${SA_EMAIL} as Viewer"
echo ""
echo " 2. GSC Access:"
echo "    Go to Google Search Console → Settings → Users and permissions"
echo "    Add ${SA_EMAIL} as Full user"
echo ""
echo " 3. Telegram Bot:"
echo "    Set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in GitHub Secrets"
echo ""

# ---------------------------------------------------------------------------
# Key rotation warning
# ---------------------------------------------------------------------------
echo "============================================================"
echo " ⚠️  KEY ROTATION REMINDER"
echo "============================================================"
echo ""
echo " The SA JSON key stored in GitHub Secrets must be rotated"
echo " every 90 days for security compliance."
echo ""
echo " Next rotation due: $(date -d '+90 days' '+%Y-%m-%d' 2>/dev/null || date -v+90d '+%Y-%m-%d' 2>/dev/null || echo 'calculate manually')"
echo ""
echo " To rotate:"
echo "   1. Generate new key: gcloud iam service-accounts keys create ..."
echo "   2. Update GitHub Secret: gh secret set GCP_SERVICE_ACCOUNT_KEY ..."
echo "   3. Delete old key: gcloud iam service-accounts keys delete ..."
echo ""
echo "============================================================"
echo " ✅ Setup complete! Review manual steps above."
echo "============================================================"
