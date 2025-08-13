import os
import pandas as pd
import psycopg2
from psycopg2.extras import execute_batch

# --- 数据库连接参数 ---
# 请根据你的实际配置修改以下信息
DB_NAME = 'stock_lv2_db'
DB_USER = 'postgres'
DB_PASSWORD = 'Gongzhulu2001' # 替换为你的PostgreSQL密码
DB_HOST = 'localhost'
DB_PORT = '5432'
# ---------------------

# --- 数据目录配置 ---
# 请将此路径修改为你的LV2数据所在的根目录
DATA_ROOT_PATH = 'E:\\lv2_202506'
# ---------------------

def connect_to_db():
    """建立数据库连接"""
    try:
        conn = psycopg2.connect(
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            host=DB_HOST,
            port=DB_PORT,
            client_encoding='UTF8'
        )
        print("成功连接到数据库！")
        return conn
    except psycopg2.OperationalError as e:
        print(f"连接数据库失败: {e}")
        return None

def create_clean_mapping(df_columns, mapping):
    """
    Creates a robust mapping dictionary by cleaning both DataFrame columns
    and mapping keys to ensure a match.
    """
    clean_mapping = {}
    
    # First, clean the mapping keys to remove leading/trailing spaces and internal spaces
    # so they can match the cleaned DataFrame columns
    cleaned_mapping = {k.strip().replace(' ', ''): v for k, v in mapping.items()}
    
    # Then, clean the DataFrame columns and create the final mapping
    for col in df_columns:
        clean_col = col.strip().replace(' ', '')
        if clean_col in cleaned_mapping:
            clean_mapping[col] = cleaned_mapping[clean_col]
            
    return clean_mapping

def process_and_insert_data(conn, file_path, table_name, columns_mapping):
    try:
        df = pd.read_csv(file_path, encoding='GBK', on_bad_lines='skip', low_memory=False)
        print(f"开始处理文件: {file_path}")
        
        # 1. 彻底清洗和重命名所有列
        # 将原始列名中的空格全部去除
        df.columns = df.columns.str.strip().str.replace(' ', '')
        df = df.loc[:, ~df.columns.str.contains('^Unnamed', regex=True)]
        
        # 使用重命名映射
        df.rename(columns={k.strip().replace(' ', ''): v for k, v, in columns_mapping.items()}, inplace=True)
        
        # 确保所有列名都匹配，不丢失任何列
        final_cols = [col for col in df.columns if col in columns_mapping.values()]
        df = df[final_cols]

        print("重命名后的列名:")
        print(df.columns.tolist())

        # 2. 核心：精确的数据类型清理和转换
        # 定义需要转换为浮点数的列（与数据库中的 NUMERIC 对应）
        float_cols = [
            'trade_price', 'trade_amount', 'iopv', 'total_amount_today', 
            'high_price', 'low_price', 'open_price', 'prev_close', 
            'ask_price_1', 'ask_price_2', 'ask_price_3', 'ask_price_4', 'ask_price_5', 
            'ask_price_6', 'ask_price_7', 'ask_price_8', 'ask_price_9', 'ask_price_10', 
            'bid_price_1', 'bid_price_2', 'bid_price_3', 'bid_price_4', 'bid_price_5', 
            'bid_price_6', 'bid_price_7', 'bid_price_8', 'bid_price_9', 'bid_price_10',
            'avg_ask_price', 'avg_bid_price', 'unweighted_index', 'price'
        ]
        
        # 定义需要转换为大整数的列（与数据库中的 BIGINT 对应）
        bigint_cols = [
            'trade_volume', 'trade_count', 'total_volume_today',
            'ask_volume_1', 'ask_volume_2', 'ask_volume_3', 'ask_volume_4', 'ask_volume_5', 
            'ask_volume_6', 'ask_volume_7', 'ask_volume_8', 'ask_volume_9', 'ask_volume_10', 
            'bid_volume_1', 'bid_volume_2', 'bid_volume_3', 'bid_volume_4', 'bid_volume_5', 
            'bid_volume_6', 'bid_volume_7', 'bid_volume_8', 'bid_volume_9', 'bid_volume_10',
            'total_ask_volume', 'total_bid_volume', 'order_id', 'exchange_order_id', 'volume'
        ]
        
        # 定义需要转换为小整数的列（与数据库中的 INTEGER 对应）
        integer_cols = [
            'total_stocks', 'stocks_up', 'stocks_down', 'stocks_flat'
        ]

        # 定义需要转换为字符串的列（与数据库中的 VARCHAR/TEXT 对应）
        text_cols = [
            'symbol', 'exchange_code', 'trade_flag', 'bs_flag', 'order_type', 'order_code'
        ]
        
        all_numeric_cols = float_cols + bigint_cols + integer_cols
        all_text_cols = text_cols

        # 根据数据库定义进行精确的类型转换
        for col in df.columns:
            if col in all_numeric_cols:
                if col in float_cols:
                    df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0.0).astype(float)
                elif col in bigint_cols or col in integer_cols:
                    df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0).astype(int)
            elif col in all_text_cols:
                df[col] = df[col].fillna('').astype(str)

        # 3. 处理日期和时间列
        if 'date' in df.columns and 'time' in df.columns:
            df['date'] = df['date'].astype(str)
            df['time'] = df['time'].astype(str)
            df['event_time'] = pd.to_datetime(
                df['date'] + ' ' + df['time'],
                format='%Y%m%d %H%M%S%f', errors='coerce'
            ).dt.tz_localize('Asia/Shanghai', ambiguous='NaT', nonexistent='NaT')
            df.dropna(subset=['event_time'], inplace=True)
            df.drop(columns=['date', 'time'], axis=1, inplace=True)
        else:
            print("警告: 缺少'date'或'time'列，跳过时间戳处理。")
        
        # 4. 构建最终的列名列表并筛选 DataFrame
        db_cols_to_insert = df.columns.tolist()
        df_to_insert = df.copy()

        # 5. 准备数据并执行批量插入
        tuples = [tuple(row) for row in df_to_insert.to_numpy()]

        print("\n--- 调试信息：即将插入的数据 ---")
        print("DataFrame 的数据类型:")
        print(df_to_insert.dtypes)
        print("\nDataFrame 的前5行数据:")
        print(df_to_insert.head())
        print("------------------------------\n")

        print("\n最终用于插入的列名:")
        print(db_cols_to_insert)
        print(f"SQL语句中列的数量: {len(db_cols_to_insert)}")
        if tuples:
            print(f"第一行数据中的列数量: {len(tuples[0])}")
            print(f"第一行数据: {tuples[0]}")
        else:
            print("没有数据行可供插入。")
        
        cols_str = ','.join(db_cols_to_insert)
        query = f"INSERT INTO {table_name} ({cols_str}) VALUES %s ON CONFLICT DO NOTHING;"
        
        with conn.cursor() as cursor:
            if not tuples:
                print(f"没有数据可插入到 {table_name} 表，跳过。")
                return
            execute_batch(cursor, query, tuples)
        conn.commit()
        print(f"成功导入 {len(df_to_insert)} 条数据到 {table_name} 表。")

    except Exception as e:
        conn.rollback()
        print(f"处理文件 {file_path} 时出错: {e}")

def main():
    conn = connect_to_db()
    if not conn:
        return

    # 定义不同文件类型和对应的数据库表及列名映射
    file_configs = {
        '逐笔成交.csv': {
            'table': 'trades',
            'mapping': {
                '万得代码': 'symbol', 
                '交易所代码': 'exchange_code', 
                '成交编号': 'trade_id', 
                '成交代码': 'trade_code',
                '委托代码': 'order_id',
                'BS标志': 'bs_flag', 
                '成交价格': 'price', 
                '成交数量': 'volume', 
                '叫卖序号': 'ask_order_id', 
                '叫买序号': 'bid_order_id', 
                '自然日': 'date', 
                '时间': 'time'
            }
        },
        '逐笔委托.csv': {
            'table': 'order_flow',
            'mapping': {
                '万得代码': 'symbol', 
                '交易所代码': 'exchange_code', 
                '委托编号': 'order_id', 
                '交易所委托号': 'exchange_order_id', 
                '委托类型': 'order_type',
                '委托代码': 'order_code',
                '委托价格': 'price', 
                '委托数量': 'volume', 
                '自然日': 'date', 
                '时间': 'time'
            }
        },
        '行情.csv': {
            'table': 'market_snapshots',
            'mapping': {
                '万得代码': 'symbol', 
                '交易所代码': 'exchange_code',
                '成交价': 'trade_price',
                '成交量': 'trade_volume',
                '成交额': 'trade_amount',
                '成交笔数': 'trade_count',
                'IOPV': 'iopv',
                '成交标志': 'trade_flag',
                'BS标志': 'bs_flag',
                '当日累计成交量': 'total_volume_today',
                '当日成交额': 'total_amount_today',
                '最高价': 'high_price',
                '最低价': 'low_price',
                '开盘价': 'open_price',
                '前收盘': 'prev_close',
                '申卖价1': 'ask_price_1', '申卖量1': 'ask_volume_1',
                '申卖价2': 'ask_price_2', '申卖量2': 'ask_volume_2',
                '申卖价3': 'ask_price_3', '申卖量3': 'ask_volume_3',
                '申卖价4': 'ask_price_4', '申卖量4': 'ask_volume_4',
                '申卖价5': 'ask_price_5', '申卖量5': 'ask_volume_5',
                '申卖价6': 'ask_price_6', '申卖量6': 'ask_volume_6',
                '申卖价7': 'ask_price_7', '申卖量7': 'ask_volume_7',
                '申卖价8': 'ask_price_8', '申卖量8': 'ask_volume_8',
                '申卖价9': 'ask_price_9', '申卖量9': 'ask_volume_9',
                '申卖价10': 'ask_price_10', '申卖量10': 'ask_volume_10',
                '申买价1': 'bid_price_1', '申买量1': 'bid_volume_1',
                '申买价2': 'bid_price_2', '申买量2': 'bid_volume_2',
                '申买价3': 'bid_price_3', '申买量3': 'bid_volume_3',
                '申买价4': 'bid_price_4', '申买量4': 'bid_volume_4',
                '申买价5': 'bid_price_5', '申买量5': 'bid_volume_5',
                '申买价6': 'bid_price_6', '申买量6': 'bid_volume_6',
                '申买价7': 'bid_price_7', '申买量7': 'bid_volume_7',
                '申买价8': 'bid_price_8', '申买量8': 'bid_volume_8',
                '申买价9': 'bid_price_9', '申买量9': 'bid_volume_9',
                '申买价10': 'bid_price_10', '申买量10': 'bid_volume_10',
                '自然日': 'date', 
                '时间': 'time',
                ' 加权平均叫卖价': 'avg_ask_price', 
                '加权平均叫买价': 'avg_bid_price',
                '叫卖总量': 'total_ask_volume',
                '叫买总量': 'total_bid_volume',
                '不加权指数': 'unweighted_index',
                '品种总数': 'total_stocks',
                '上涨品种数': 'stocks_up',
                '下跌品种数': 'stocks_down',
                '持平品种数': 'stocks_flat'
            }
        }
    }

    for dirpath, dirnames, filenames in os.walk(DATA_ROOT_PATH):
        for filename in filenames:
            for file_type, config in file_configs.items():
                if filename == file_type:
                    full_file_path = os.path.join(dirpath, filename)
                    process_and_insert_data(conn, full_file_path, config['table'], config['mapping'])

    conn.close()
    print("\n所有文件处理完毕。数据库连接已关闭。")

if __name__ == '__main__':
    main()