#!/bin/bash
# =============================================================================
# HyperPulse Site — Deployment on Digital Ocean
# =============================================================================

echo "⚡ Deploying HyperPulse site..."

# 1. Install nginx if not present
if ! command -v nginx &> /dev/null; then
    echo "📦 Installing nginx..."
    apt update && apt install -y nginx
fi

# 2. Create site directory
echo "📁 Creating site directory..."
mkdir -p /var/www/hyperpulse/blog
mkdir -p /var/www/hyperpulse/fr/blog

# 3. Copy files
echo "📋 Copying files..."
cp index.html /var/www/hyperpulse/
cp favicon.svg /var/www/hyperpulse/
cp blog/index.html /var/www/hyperpulse/blog/
cp fr/index.html /var/www/hyperpulse/fr/
cp fr/blog/index.html /var/www/hyperpulse/fr/blog/

# 4. Setup nginx
echo "🔧 Configuring nginx..."
cp nginx-hyperpulse.conf /etc/nginx/sites-available/hyperpulse
ln -sf /etc/nginx/sites-available/hyperpulse /etc/nginx/sites-enabled/
rm -f /etc/nginx/sites-enabled/default  # Remove default site

# 5. Test and reload
echo "✅ Testing nginx config..."
nginx -t && systemctl reload nginx

echo ""
echo "============================================"
echo "  ⚡ HyperPulse site deployed!"
echo "  http://$(hostname -I | awk '{print $1}')"
echo "============================================"
echo ""
echo "NEXT STEPS:"
echo ""
echo "1. Point DNS on OVH:"
echo "   hyper-pulse.xyz → A record → $(hostname -I | awk '{print $1}')"
echo "   www.hyper-pulse.xyz → CNAME → hyper-pulse.xyz"
echo ""
echo "2. Setup SSL (after DNS propagation):"
echo "   apt install certbot python3-certbot-nginx"
echo "   certbot --nginx -d hyper-pulse.xyz -d www.hyper-pulse.xyz"
echo ""
echo "3. After SSL, uncomment HTTPS block in:"
echo "   /etc/nginx/sites-available/hyperpulse"
echo "   And uncomment the HTTP→HTTPS redirect"
echo "   Then: nginx -t && systemctl reload nginx"
