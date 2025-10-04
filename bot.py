import os
import asyncio
import logging
from aiogram import Bot, Dispatcher, types, F
from aiogram.filters import Command
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
import aiohttp
from pymongo import MongoClient
from datetime import datetime, timedelta
import base58
import time
import json

# Configuration - Railway will use environment variables
TELEGRAM_API_KEY = os.getenv('TELEGRAM_API_KEY', '7674751889:AAGj4PMlqgoJZy0Mfwz6QuUmSuMlIJ4Vpf8')
ADMIN_CHAT_ID = int(os.getenv('ADMIN_CHAT_ID', '6368654401'))
MONGODB_CONN_STRING = os.getenv('MONGODB_CONN_STRING', 'mongodb+srv://dualacct298_db_user:vALO5Uj8GOLX2cpg@cluster0.ap9qvgs.mongodb.net/?retryWrites=true&w=majority&appName=Cluster0')

# Bot setup
bot = Bot(token=TELEGRAM_API_KEY)
dp = Dispatcher()

# MongoDB setup
client = MongoClient(MONGODB_CONN_STRING)
db = client['solana_monitor_bot']
monitors_col = db['monitors']
alerts_col = db['alerts']
users_col = db['users']
tokens_col = db['token_cache']

# Constants
MIN_AMOUNT_USD = 20.0
SOL_PRICE_API = "https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd"
TOKEN_PRICE_API = "https://api.coingecko.com/api/v3/simple/token_price/solana"
HELIUS_API_KEY = "1bea518d-d7bd-48e9-ae01-e6fffd322a40"

# Global variables
sol_price_cache = None
sol_price_last_update = 0
token_cache = {}

# ==================== PRICE & TOKEN FUNCTIONS ====================
async def get_sol_price():
    global sol_price_cache, sol_price_last_update
    current_time = time.time()
    if sol_price_cache and (current_time - sol_price_last_update) < 30:
        return sol_price_cache
    
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(SOL_PRICE_API, timeout=10) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    sol_price_cache = data.get('solana', {}).get('usd', 0)
                    sol_price_last_update = current_time
                    return sol_price_cache
    except Exception as e:
        logging.error(f"Price fetch error: {e}")
    
    return sol_price_cache or 0

async def get_token_price(mint_address):
    if mint_address in token_cache:
        if time.time() - token_cache[mint_address]['timestamp'] < 300:
            return token_cache[mint_address]['price']
    
    try:
        cached = tokens_col.find_one({'mint': mint_address})
        if cached and (time.time() - cached.get('last_updated', 0)) < 3600:
            price = cached.get('price', 0)
            token_cache[mint_address] = {'price': price, 'timestamp': time.time()}
            return price
        
        async with aiohttp.ClientSession() as session:
            url = f"{TOKEN_PRICE_API}?contract_addresses={mint_address}&vs_currencies=usd"
            async with session.get(url, timeout=10) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    price = data.get(mint_address, {}).get('usd', 0)
                    if price > 0:
                        token_cache[mint_address] = {'price': price, 'timestamp': time.time()}
                        tokens_col.update_one(
                            {'mint': mint_address},
                            {'$set': {'price': price, 'last_updated': time.time()}},
                            upsert=True
                        )
                        return price
        
        jupiter_price = await get_jupiter_price(mint_address)
        if jupiter_price > 0:
            token_cache[mint_address] = {'price': jupiter_price, 'timestamp': time.time()}
            tokens_col.update_one(
                {'mint': mint_address},
                {'$set': {'price': jupiter_price, 'last_updated': time.time()}},
                upsert=True
            )
            return jupiter_price
            
    except Exception as e:
        logging.error(f"Token price error for {mint_address}: {e}")
    
    return 0

async def get_jupiter_price(mint_address):
    try:
        url = f"https://quote-api.jup.ag/v6/price?ids={mint_address}"
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=10) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get('data', {}).get(mint_address, {}).get('price', 0)
    except Exception as e:
        logging.error(f"Jupiter price error: {e}")
    return 0

# ==================== WALLET MANAGEMENT ====================
def get_wallet_label(wallet_address, wallet_number):
    return f"Wallet {wallet_number} ({wallet_address[:4]}...{wallet_address[-4:]})"

def get_user_wallet_count(user_id):
    return monitors_col.count_documents({'user_id': user_id})

def get_next_wallet_number(user_id):
    return get_user_wallet_count(user_id) + 1

# ==================== TRANSACTION ANALYSIS ====================
async def analyze_transaction(tx_data, wallet_address, wallet_label):
    try:
        sol_alert = await analyze_sol_transfer(tx_data, wallet_address, wallet_label)
        if sol_alert:
            return sol_alert
        
        token_alert = await analyze_token_transfers(tx_data, wallet_address, wallet_label)
        if token_alert:
            return token_alert
        
        nft_alert = await analyze_nft_transfers(tx_data, wallet_address, wallet_label)
        if nft_alert:
            return nft_alert
            
    except Exception as e:
        logging.error(f"Transaction analysis error: {e}")
    
    return None

async def analyze_sol_transfer(tx_data, wallet_address, wallet_label):
    try:
        if 'nativeTransfers' in tx_data:
            for transfer in tx_data['nativeTransfers']:
                if transfer.get('toUserAccount') == wallet_address or transfer.get('fromUserAccount') == wallet_address:
                    sol_amount = transfer.get('amount', 0) / 1e9
                    usd_amount = sol_amount * await get_sol_price()
                    
                    if usd_amount >= MIN_AMOUNT_USD:
                        return await create_alert_data(tx_data, wallet_address, wallet_label, sol_amount, usd_amount, 'SOL', 'SOL')
    except Exception as e:
        logging.error(f"SOL analysis error: {e}")
    return None

async def analyze_token_transfers(tx_data, wallet_address, wallet_label):
    try:
        if 'tokenTransfers' in tx_data:
            for transfer in tx_data['tokenTransfers']:
                if transfer.get('toUserAccount') == wallet_address or transfer.get('fromUserAccount') == wallet_address:
                    mint = transfer.get('mint', '')
                    token_amount = transfer.get('tokenAmount', 0)
                    
                    if mint:
                        token_info = await get_token_metadata(mint)
                        token_price = await get_token_price(mint)
                        usd_amount = token_amount * token_price
                        
                        if usd_amount >= MIN_AMOUNT_USD:
                            token_symbol = token_info.get('symbol', mint[:8])
                            token_name = token_info.get('name', 'Unknown Token')
                            return await create_alert_data(tx_data, wallet_address, wallet_label, token_amount, usd_amount, token_symbol, token_name, mint)
    except Exception as e:
        logging.error(f"Token analysis error: {e}")
    return None

async def analyze_nft_transfers(tx_data, wallet_address, wallet_label):
    try:
        if 'tokenTransfers' in tx_data:
            for transfer in tx_data['tokenTransfers']:
                if (transfer.get('toUserAccount') == wallet_address or transfer.get('fromUserAccount') == wallet_address) and transfer.get('tokenAmount', 0) == 1:
                    mint = transfer.get('mint', '')
                    if mint:
                        nft_price = 20.0
                        return await create_alert_data(tx_data, wallet_address, wallet_label, 1, nft_price, 'NFT', 'NFT', mint)
    except Exception as e:
        logging.error(f"NFT analysis error: {e}")
    return None

async def get_token_metadata(mint_address):
    try:
        url = f"https://api.helius.xyz/v0/tokens/metadata?api-key={HELIUS_API_KEY}"
        payload = {"mintAccounts": [mint_address]}
        
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, timeout=10) as response:
                if response.status == 200:
                    data = await response.json()
                    if data and len(data) > 0:
                        return data[0]
    except Exception as e:
        logging.error(f"Token metadata error: {e}")
    return {}

async def create_alert_data(tx_data, wallet_address, wallet_label, amount, usd_amount, symbol, name, mint=None):
    tx_signature = tx_data.get('signature', '')
    timestamp = datetime.fromtimestamp(tx_data.get('timestamp', time.time()))
    
    is_incoming = await is_incoming_transfer(tx_data, wallet_address, mint)
    
    return {
        'signature': tx_signature,
        'signature_short': tx_signature[:10] + '...',
        'amount': amount,
        'amount_usd': usd_amount,
        'timestamp': timestamp,
        'type': 'INCOMING' if is_incoming else 'OUTGOING',
        'symbol': symbol,
        'name': name,
        'mint': mint,
        'wallet_label': wallet_label,
        'wallet_address': wallet_address,
        'url': f"https://solscan.io/tx/{tx_signature}",
        'asset_type': 'SOL' if symbol == 'SOL' else 'TOKEN' if mint else 'NFT'
    }

async def is_incoming_transfer(tx_data, wallet_address, mint=None):
    try:
        if mint:
            if 'tokenTransfers' in tx_data:
                for transfer in tx_data['tokenTransfers']:
                    if transfer.get('mint') == mint and transfer.get('toUserAccount') == wallet_address:
                        return True
        else:
            if 'nativeTransfers' in tx_data:
                for transfer in tx_data['nativeTransfers']:
                    if transfer.get('toUserAccount') == wallet_address:
                        return True
    except Exception as e:
        logging.error(f"Incoming check error: {e}")
    return False

# ==================== ALERT SYSTEM ====================
async def send_elite_alert(user_id, alert_data):
    emoji = "💰" if alert_data['type'] == 'INCOMING' else "📤"
    direction = "INCOMING 🟢" if alert_data['type'] == 'INCOMING' else "OUTGOING 🔴"
    asset_emoji = "💎" if alert_data['asset_type'] == 'SOL' else "🪙" if alert_data['asset_type'] == 'TOKEN' else "🖼️"
    
    alert_message = (
        f"🚨 GODMODE ALERT ACTIVATED 🚨\n\n"
        f"{asset_emoji} {alert_data['symbol']} {direction} {asset_emoji}\n"
        f"From: {alert_data['wallet_label']}\n"
        f"═══════════════════════\n"
        f"Asset: {alert_data['name']}\n"
        f"Amount: {alert_data['amount']:,.4f} {alert_data['symbol']}\n"
        f"Value: ${alert_data['amount_usd']:,.2f} USD\n"
        f"Time: {alert_data['timestamp'].strftime('%H:%M:%S')}\n"
        f"Date: {alert_data['timestamp'].strftime('%Y-%m-%d')}\n"
        f"═══════════════════════\n\n"
        f"Transaction: {alert_data['signature_short']}\n"
        f"Asset Type: {alert_data['asset_type']}\n"
        f"View on Solscan: {alert_data['url']}\n\n"
        f"Multi-Asset Monitoring Active"
    )
    
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="View Transaction", url=alert_data['url'])],
        [InlineKeyboardButton(text="Portfolio", callback_data="portfolio"),
         InlineKeyboardButton(text="Settings", callback_data="settings")]
    ])
    
    try:
        await bot.send_message(user_id, alert_message, reply_markup=keyboard)
        alerts_col.insert_one({
            'user_id': user_id,
            'alert_data': alert_data,
            'sent_at': datetime.utcnow(),
            'status': 'delivered'
        })
    except Exception as e:
        logging.error(f"Alert send failed: {e}")

# ==================== BUTTON-BASED INTERFACE ====================
def get_main_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Add Wallet", callback_data="add_wallet")],
        [InlineKeyboardButton(text="📋 My Wallets", callback_data="list_wallets"),
         InlineKeyboardButton(text="📊 Portfolio", callback_data="portfolio")],
        [InlineKeyboardButton(text="📈 Statistics", callback_data="stats"),
         InlineKeyboardButton(text="ℹ️ Help", callback_data="help")]
    ])

def get_back_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔙 Back to Main", callback_data="main_menu")]
    ])

def get_wallet_management_keyboard(wallets):
    keyboard = []
    for wallet in wallets:
        wallet_label = wallet['wallet_label']
        keyboard.append([InlineKeyboardButton(text=f"❌ Remove {wallet_label}", callback_data=f"remove_{wallet['wallet_address']}")])
    keyboard.append([InlineKeyboardButton(text="🔙 Back to Main", callback_data="main_menu")])
    return InlineKeyboardMarkup(inline_keyboard=keyboard)

# ==================== BOT COMMAND HANDLERS ====================
@dp.message(Command("start"))
async def cmd_start(message: types.Message):
    user_id = message.from_user.id
    users_col.update_one(
        {'user_id': user_id},
        {'$set': {'username': message.from_user.username, 'first_seen': datetime.utcnow()}},
        upsert=True
    )
    
    welcome_text = (
        "🦅 SOLANA GODMODE MONITOR 🦅\n\n"
        "Complete Multi-Asset Tracking\n\n"
        "Now Monitoring:\n"
        "• 💎 SOL Transfers\n"
        "• 🪙 ALL SPL Tokens\n"
        "• 🖼️ NFT Transfers\n"
        "• 🔔 Real-time Alerts\n\n"
        "Use the buttons below to manage your wallets!"
    )
    
    await message.answer(welcome_text, reply_markup=get_main_keyboard())

# ==================== CALLBACK HANDLERS ====================
@dp.callback_query(F.data == "main_menu")
async def main_menu_callback(callback: types.CallbackQuery):
    await callback.message.edit_text(
        "🦅 SOLANA GODMODE MONITOR\n\nChoose an option:",
        reply_markup=get_main_keyboard()
    )
    await callback.answer()

@dp.callback_query(F.data == "add_wallet")
async def add_wallet_callback(callback: types.CallbackQuery):
    user_id = callback.from_user.id
    wallet_count = get_user_wallet_count(user_id)
    
    if wallet_count >= 10:
        await callback.message.edit_text(
            "❌ Maximum 10 wallets allowed per user\n\n"
            "Please remove some wallets before adding new ones.",
            reply_markup=get_back_keyboard()
        )
        return
    
    await callback.message.edit_text(
        "📥 Add New Wallet\n\n"
        "Please send me your Solana wallet address.\n"
        "It should be 44 characters long.\n\n"
        "Example: D8w4Y... (44 characters total)",
        reply_markup=get_back_keyboard()
    )
    await callback.answer()

@dp.callback_query(F.data == "list_wallets")
async def list_wallets_callback(callback: types.CallbackQuery):
    user_id = callback.from_user.id
    wallets = list(monitors_col.find({'user_id': user_id}))
    
    if not wallets:
        await callback.message.edit_text(
            "❌ No wallets being monitored\n\n"
            "Add your first wallet to start monitoring!",
            reply_markup=get_back_keyboard()
        )
        return
    
    wallet_text = "📋 YOUR MONITORED WALLETS\n\n"
    for wallet in wallets:
        alerts = wallet.get('alert_count', 0)
        status = "🟢 Active" if wallet.get('active', True) else "🔴 Inactive"
        wallet_text += f"{wallet['wallet_label']}\nAlerts: {alerts} | {status}\n\n"
    
    await callback.message.edit_text(
        wallet_text,
        reply_markup=get_wallet_management_keyboard(wallets)
    )
    await callback.answer()

@dp.callback_query(F.data.startswith("remove_"))
async def remove_wallet_callback(callback: types.CallbackQuery):
    user_id = callback.from_user.id
    wallet_address = callback.data.replace("remove_", "")
    
    result = monitors_col.delete_one({'user_id': user_id, 'wallet_address': wallet_address})
    
    if result.deleted_count > 0:
        await callback.message.edit_text(
            f"✅ Wallet removed from monitoring\n\n"
            f"Wallet: {wallet_address[:8]}...{wallet_address[-4:]}\n"
            f"Status: Removed ✅",
            reply_markup=get_back_keyboard()
        )
    else:
        await callback.message.edit_text(
            "❌ Wallet not found in your monitored list",
            reply_markup=get_back_keyboard()
        )
    await callback.answer()

@dp.callback_query(F.data == "portfolio")
async def portfolio_callback(callback: types.CallbackQuery):
    user_id = callback.from_user.id
    wallets = list(monitors_col.find({'user_id': user_id}))
    
    if not wallets:
        await callback.message.edit_text(
            "❌ No wallets being monitored",
            reply_markup=get_back_keyboard()
        )
        return
    
    report = "🏆 ELITE PORTFOLIO REPORT\n\n"
    total_value = 0
    
    for wallet in wallets:
        wallet_addr = wallet['wallet_address']
        balances = await get_wallet_balances(wallet_addr)
        
        sol_balance = balances.get('nativeBalance', 0) / 1e9
        sol_value = sol_balance * await get_sol_price()
        total_value += sol_value
        
        report += f"{wallet['wallet_label']}\n"
        report += f"SOL: {sol_balance:.4f} (${sol_value:.2f})\n"
        
        token_balances = balances.get('tokens', [])
        if token_balances:
            token_count = len([t for t in token_balances if t.get('amount', 0) > 0])
            report += f"Tokens: {token_count} assets\n"
        
        report += f"Alerts: {wallet.get('alert_count', 0)}\n"
        report += "────────────────────\n"
    
    report += f"\nTOTAL PORTFOLIO VALUE: ${total_value:,.2f}\n"
    report += f"ACTIVE MONITORS: {len(wallets)}\n"
    report += f"MINIMUM ALERT: ${MIN_AMOUNT_USD}\n"
    report += "TRACKING: SOL + Tokens + NFTs"
    
    await callback.message.edit_text(report, reply_markup=get_back_keyboard())
    await callback.answer()

@dp.callback_query(F.data == "stats")
async def stats_callback(callback: types.CallbackQuery):
    total_monitors = monitors_col.count_documents({})
    total_alerts = alerts_col.count_documents({})
    total_users = len(users_col.distinct('user_id'))
    
    stats_text = (
        "📊 GODMODE STATISTICS\n\n"
        f"Total Users: {total_users}\n"
        f"Active Monitors: {total_monitors}\n"
        f"Alerts Sent: {total_alerts}\n"
        f"Min Alert Amount: ${MIN_AMOUNT_USD}\n"
        f"SOL Price: ${await get_sol_price():.2f}\n"
        f"Tracking: SOL + Tokens + NFTs\n"
        f"Update Frequency: 15s\n\n"
        f"Multi-Asset Monitoring Active"
    )
    
    await callback.message.edit_text(stats_text, reply_markup=get_back_keyboard())
    await callback.answer()

@dp.callback_query(F.data == "help")
async def help_callback(callback: types.CallbackQuery):
    help_text = (
        "🦅 SOLANA GODMODE MONITOR - HELP\n\n"
        "What I Monitor:\n"
        "• 💎 SOL transfers ≥ $20\n"
        "• 🪙 ALL SPL tokens ≥ $20\n"
        "• 🖼️ NFT transfers\n"
        "• ⚡ Real-time alerts\n\n"
        "How to Use:\n"
        "1. Click 'Add Wallet' to add a new wallet\n"
        "2. Use 'My Wallets' to view and manage\n"
        "3. Check 'Portfolio' for asset overview\n"
        "4. Receive automatic alerts for $20+ transactions\n\n"
        "Features:\n"
        "• Real-time $20+ alerts\n"
        "• SOL + Token + NFT tracking\n"
        "• Portfolio value tracking\n"
        "• Multi-wallet support\n\n"
        "Need help? Just ask!"
    )
    
    await callback.message.edit_text(help_text, reply_markup=get_back_keyboard())
    await callback.answer()

@dp.callback_query(F.data == "settings")
async def settings_callback(callback: types.CallbackQuery):
    settings_text = (
        "⚙️ GODMODE SETTINGS\n\n"
        "Alert Threshold: $20+\n"
        "Monitoring: Real-time\n"
        "Update Frequency: 15s\n"
        "Asset Types: SOL + Tokens + NFTs\n"
        "API Provider: Helius\n\n"
        "Use the main menu for all options"
    )
    
    await callback.message.edit_text(settings_text, reply_markup=get_back_keyboard())
    await callback.answer()

# ==================== WALLET ADDRESS HANDLER ====================
@dp.message()
async def handle_wallet_address(message: types.Message):
    user_id = message.from_user.id
    wallet_address = message.text.strip()
    
    if not is_valid_solana_address(wallet_address):
        await message.answer(
            "❌ Invalid Solana wallet address\n\n"
            "Please make sure it's 44 characters long.\n"
            "Example: D8w4Y... (44 characters total)",
            reply_markup=get_back_keyboard()
        )
        return
    
    existing = monitors_col.find_one({'user_id': user_id, 'wallet_address': wallet_address})
    if existing:
        await message.answer(
            "⚠️ Wallet already being monitored",
            reply_markup=get_back_keyboard()
        )
        return
    
    wallet_number = get_next_wallet_number(user_id)
    wallet_label = get_wallet_label(wallet_address, wallet_number)
    
    monitors_col.insert_one({
        'user_id': user_id,
        'wallet_address': wallet_address,
        'wallet_label': wallet_label,
        'wallet_number': wallet_number,
        'active': True,
        'created_at': datetime.utcnow(),
        'last_checked': int(time.time()),
        'alert_count': 0
    })
    
    await message.answer(
        f"✅ WALLET ADDED TO GODMODE MONITORING ✅\n\n"
        f"Label: {wallet_label}\n"
        f"Alerts: ${MIN_AMOUNT_USD}+ transactions\n"
        f"Tracking: SOL + Tokens + NFTs\n"
        f"Status: Active\n\n"
        f"You will receive instant alerts!",
        reply_markup=get_main_keyboard()
    )

# ==================== MONITORING SERVICE ====================
async def get_wallet_balances(wallet_address):
    try:
        url = f"https://api.helius.xyz/v0/addresses/{wallet_address}/balances?api-key={HELIUS_API_KEY}"
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=10) as response:
                if response.status == 200:
                    return await response.json()
    except Exception as e:
        logging.error(f"Balance check failed: {e}")
    return {}

async def get_transaction_history(wallet_address, limit=5):
    try:
        url = f"https://api.helius.xyz/v0/addresses/{wallet_address}/transactions?api-key={HELIUS_API_KEY}&limit={limit}"
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=10) as response:
                if response.status == 200:
                    return await response.json()
    except Exception as e:
        logging.error(f"Transaction history failed: {e}")
    return []

async def start_monitoring_service():
    while True:
        try:
            active_monitors = list(monitors_col.find({'active': True}))
            
            for monitor in active_monitors:
                await check_wallet_transactions(monitor)
            
            await asyncio.sleep(15)
            
        except Exception as e:
            logging.error(f"Monitoring service error: {e}")
            await asyncio.sleep(30)

async def check_wallet_transactions(monitor):
    try:
        wallet_address = monitor['wallet_address']
        wallet_label = monitor['wallet_label']
        last_checked = monitor.get('last_checked', 0)
        
        transactions = await get_transaction_history(wallet_address, limit=5)
        
        for tx_data in transactions:
            tx_timestamp = tx_data.get('timestamp', 0)
            if tx_timestamp > last_checked:
                alert_data = await analyze_transaction(tx_data, wallet_address, wallet_label)
                if alert_data:
                    await send_elite_alert(monitor['user_id'], alert_data)
                    monitors_col.update_one(
                        {'_id': monitor['_id']},
                        {'$inc': {'alert_count': 1}}
                    )
        
        monitors_col.update_one(
            {'_id': monitor['_id']},
            {'$set': {'last_checked': int(time.time())}}
        )
                        
    except Exception as e:
        logging.error(f"Transaction check failed: {e}")

def is_valid_solana_address(address):
    clean_address = address.strip()
    if len(clean_address) != 44:
        return False
    try:
        decoded = base58.b58decode(clean_address)
        return len(decoded) == 32
    except Exception:
        return False

# ==================== MAIN FUNCTION ====================
async def main():
    # Configure logging for Railway
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    logging.info("🦅 Solana GodMode Monitor Starting on Railway...")
    
    try:
        # Start monitoring service
        asyncio.create_task(start_monitoring_service())
        
        # Start bot polling
        await dp.start_polling(bot)
    except Exception as e:
        logging.error(f"Failed to start bot: {e}")
        raise

if __name__ == "__main__":
    asyncio.run(main())