import logging
from mysqldbpoolnew import get_connection
from web3 import Web3
import time
from main import *

# 假设这里有 get_contract_instance 和 TOKEN_ABI 的定义
# 由于原代码中未给出，这里先占位
def get_contract_instance(contract_address, abi):
    pass

TOKEN_ABI = []

def connect_to_network():
    """
    连接到 BNB Chain 测试网
    :return: Web3 实例
    """
    w3 = Web3(Web3.HTTPProvider('https://bsc-dataseed3.defibit.io'))
    if not w3.is_connected():
        print("无法连接到以太坊节点，请检查节点地址和状态。")
    else:
        print("已成功连接到以太坊节点。")
    return w3

def get_public_address_from_private_key(w3, private_key):
    """
    根据私钥获取对应的公钥地址
    :param w3: Web3 实例
    :param private_key: 私钥字符串
    :return: 公钥地址
    """
    try:
        account = w3.eth.account.from_key(private_key)
        return account.address
    except Exception as e:
        print(f"获取公钥地址时出现错误: {e}")
        return None

def get_native_balance(w3, address):
    return w3.eth.get_balance(address)

def transfer_tokens(w3, contract_address, sender_address, private_key, recipient_address, transfer_value):
    """
    转账代币
    :param w3: Web3 实例
    :param contract_address: 合约地址
    :param sender_address: 发送者地址
    :param private_key: 发送者私钥
    :param recipient_address: 接收者地址
    :param transfer_value: 转账数量
    :return: 交易收据
    """
    max_retries = 3
    for retry in range(max_retries):
        try:
            contract = get_contract_instance(contract_address, TOKEN_ABI)
            sender_address = Web3.to_checksum_address(sender_address)
            recipient_address = Web3.to_checksum_address(recipient_address)
            nonce = w3.eth.get_transaction_count(sender_address)
            tx = contract.functions.transfer(recipient_address, transfer_value).build_transaction({
                'from': sender_address,
                'nonce': nonce,
                'gas': 200000,
                'gasPrice': w3.eth.gas_price
            })
            signed_tx = w3.eth.account.sign_transaction(tx, private_key=private_key)
            tx_hash = w3.eth.send_raw_transaction(signed_tx.raw_transaction)
            print(f"发送代币到 {recipient_address}，交易哈希: {tx_hash.hex()}")
            tx_receipt = w3.eth.wait_for_transaction_receipt(tx_hash)
            print(f"发送代币到 {recipient_address}，交易确认: {tx_receipt}")
            return tx_receipt
        except Exception as e:
            if retry < max_retries - 1:
                print(f"发送代币到 {recipient_address} 时出现错误，重试第 {retry + 1} 次: {e}")
                time.sleep(5)
            else:
                print(f"发送代币到 {recipient_address} 时出现错误，已达到最大重试次数: {e}")
    return None

def balance_tokens(w3, contract_address, user_address):
    """
    查询代币余额
    :param w3: Web3 实例
    :param contract_address: 合约地址
    :param user_address: 用户地址
    :return: 代币余额
    """
    try:
        contract = get_contract_instance(contract_address, TOKEN_ABI)
        user_address = Web3.to_checksum_address(user_address)
        balance = contract.functions.balanceOf(user_address).call()
        print(f'地址 {user_address} 的代币余额: {balance}')
        return balance
    except Exception as e:
        print(f"查询余额时出现错误: {e}")
        return None

def transfer_native_tokens(w3, sender_account, private_key, recipient_address, transfer_value):
    """
    转账原生代币
    :param w3: Web3 实例
    :param sender_account: 发送者账户
    :param private_key: 发送者私钥
    :param recipient_address: 接收者地址
    :param transfer_value: 转账数量
    :return: 交易哈希
    """
    max_retries = 3
    for retry in range(max_retries):
        try:
            # 1. Build a new tx
            transaction = {
                'from': sender_account,
                'to': recipient_address,
                'value': transfer_value,
                'nonce': w3.eth.get_transaction_count(sender_account),
                'gas': 200000,
                'maxFeePerGas': 2000000000,
                'maxPriorityFeePerGas': 1000000000,
                'chainId': 56  # 明确指定 BNB Chain 测试网的链 ID
            }

            # 2. Sign tx with a private key
            signed = w3.eth.account.sign_transaction(transaction, private_key)

            # 3. Send the signed transaction
            tx_hash = w3.eth.send_raw_transaction(signed.raw_transaction)
            tx = w3.eth.get_transaction(tx_hash)
            assert tx["from"] == sender_account
            print(f"发送原生代币到 {recipient_address}，交易哈希: {tx_hash.hex()}")
            return tx_hash
        except Exception as e:
            if retry < max_retries - 1:
                print(f"发送原生代币到 {recipient_address} 时出现错误，重试第 {retry + 1} 次: {e}")
                # time.sleep(5)
                transfer_value = get_native_balance(w3, sender_account)
            else:
                print(f"发送原生代币到 {recipient_address} 时出现错误，已达到最大重试次数: {e}")
    return None

def get_private_keys_from_db():
    conn = get_connection()
    cursor = conn.cursor()
    try:
        cursor.execute("select t.private_key from cd_wallet t where t.wallet_address='0x4EADcb256ec91c3E88861529DD2c231a81c010C4'")
        rows = cursor.fetchall()
        return [row[0] for row in rows]
    except Exception as e:
        logging.error(f"从数据库获取私钥时出现错误: {e}")
        return []
    finally:
        cursor.close()
        conn.close()

def transfer_native_tokens3(sender_account, private_key, recipient_address):
    """
    转账原生代币，转走账户剩余的所有钱
    :param sender_account: 发送者账户
    :param private_key: 发送者私钥
    :param recipient_address: 接收者地址
    :return: 交易哈希
    """
    w3 = Web3(Web3.HTTPProvider('https://delicate-muddy-haze.bsc.quiknode.pro/5f1564d305b7b326c51335fc4237e9db9ac537bd'))
    max_retries = 3
    for retry in range(max_retries):
        try:
            # 获取账户余额
            balance = get_native_balance(w3, sender_account)

            # 构建一个基本的交易，用于估算 gas
            base_transaction = {
                'from': sender_account,
                'to': recipient_address,
                'value': 0,
                'nonce': w3.eth.get_transaction_count(sender_account),
                'chainId': 56
            }
            # 估算 gas
            gas = w3.eth.estimate_gas(base_transaction)
            gas_price = w3.eth.gas_price
            gas_cost = gas * gas_price

            # 计算可转账的金额
            transfer_value = balance - gas_cost
            if transfer_value <= 0:
                print(f"账户 {sender_account} 余额不足以支付燃料费，无法完成转账。")
                return None

            # 构建最终的交易
            transaction = {
                'from': sender_account,
                'to': recipient_address,
                'value': transfer_value,
                'nonce': w3.eth.get_transaction_count(sender_account),
                'gas': gas,
                'gasPrice': gas_price,
                'chainId': 56
            }

            # 签署交易
            signed = w3.eth.account.sign_transaction(transaction, private_key)

            # 发送交易
            tx_hash = w3.eth.send_raw_transaction(signed.raw_transaction)
            tx = w3.eth.get_transaction(tx_hash)
            assert tx["from"] == sender_account
            print(f"发送原生代币到 {recipient_address}，交易哈希: {tx_hash.hex()}")
            return tx_hash
        except Exception as e:
            if retry < max_retries - 1:
                print(f"发送原生代币到 {recipient_address} 时出现错误，重试第 {retry + 1} 次: {e}")
                time.sleep(5)
            else:
                print(f"发送原生代币到 {recipient_address} 时出现错误，已达到最大重试次数: {e}")
    return None

w3 = connect_to_network()
contract_address = '0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c'
recipient = '0xe0bBaAFa7Ce5177F9fde0F0bC84935E3e64EF7eD'
recipient_key = 'ac0087b4e62f000f5047ae8d8fa0ecc65a2130dd982b4191956455d56faccb83'

newkeys = get_private_keys_from_db()
for newkey in newkeys:
    print(newkey)
    #value = 0.1 * 10 ** 18
    #print(value)
    public_address = get_public_address_from_private_key(w3, newkey)
    if public_address:
        print(public_address)
        #balance_tokens(w3, contract_address, public_address)
        #transfer_tokens(w3, contract_address, recipient, recipient_key, public_address, value)
        #print(f'public_address{public_address}')
        native_balance = get_native_balance(w3, public_address)
        print(native_balance)
        if native_balance!= 0:
            value = 0.8
            amount_in = Web3.to_wei(value, 'ether')
            
            print(native_balance)
            #print(amount_in)
            #transfer_native_tokens2( public_address, newkey, recipient,amount_in)
    