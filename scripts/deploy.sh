#!/bin/bash

set -e

# Deployment script for production

echo "🚀 Starting deployment of MongoDB to Snowflake Pipeline"

# Set variables
NAMESPACE="data-pipeline"
IMAGE_TAG=${1:-latest}
ENVIRONMENT=${2:-production}

echo "📋 Deployment Configuration:"
echo "  Namespace: $NAMESPACE"
echo "  Image Tag: $IMAGE_TAG"  
echo "  Environment: $ENVIRONMENT"

# Create namespace if it doesn't exist
echo "📦 Creating namespace..."
kubectl create namespace $NAMESPACE --dry-run=client -o yaml | kubectl apply -f -

# Apply secrets (should be managed separately in production)
echo "🔐 Applying secrets..."
if [ -f "k8s/secrets-$ENVIRONMENT.yaml" ]; then
    kubectl apply -f "k8s/secrets-$ENVIRONMENT.yaml" -n $NAMESPACE
else
    echo "⚠️  Warning: No environment-specific secrets found"
    kubectl apply -f k8s/secrets.yaml -n $NAMESPACE
fi

# Update image tag in deployment
echo "🏷️  Updating image tag..."
sed -i "s|data-pipeline:latest|data-pipeline:$IMAGE_TAG|g" k8s/deployment.yaml

# Apply Kubernetes manifests
echo "📋 Applying Kubernetes manifests..."
kubectl apply -f k8s/deployment.yaml -n $NAMESPACE
kubectl apply -f k8s/service.yaml -n $NAMESPACE

# Wait for deployment to be ready
echo "⏳ Waiting for deployment to be ready..."
kubectl rollout status deployment/dagster-webserver -n $NAMESPACE --timeout=300s

# Verify deployment
echo "✅ Verifying deployment..."
kubectl get pods -n $NAMESPACE
kubectl get services -n $NAMESPACE

# Run smoke tests
echo "🧪 Running smoke tests..."
DAGSTER_SERVICE_IP=$(kubectl get service dagster-service -n $NAMESPACE -o jsonpath='{.status.loadBalancer.ingress[0].ip}')
if [ ! -z "$DAGSTER_SERVICE_IP" ]; then
    echo "🌐 Dagster UI available at: http://$DAGSTER_SERVICE_IP:3000"
    
    # Simple health check
    if curl -f -s "http://$DAGSTER_SERVICE_IP:3000" > /dev/null; then
        echo "✅ Health check passed"
    else
        echo "❌ Health check failed"
        exit 1
    fi
else
    echo "⚠️  LoadBalancer IP not yet assigned"
fi

echo "🎉 Deployment completed successfully!"