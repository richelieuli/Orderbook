import os
import pandas as pd
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

# --- 数据库连接参数 ---
DB_HOST = os.environ.get('DB_HOST')
DB_NAME = os.environ.get('DB_NAME')
DB_USER = os.environ.get('DB_USER')
DB_PASSWORD = os.environ.get('DB_PASSWORD')
DB_PORT = '5432'
# ---------------------

# --- 数据目录配置 ---
DATA_ROOT_PATH = r'E:\lv2_202506'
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
    Clean mapping keys and match to DataFrame columns.
    Returns mapping in form {原DataFrame列名: 目标列名}
    """
    cleaned_mapping = {k.strip().replace(' ', ''): v for k, v in mapping.items()}
    final_map = {}
    for col in df_columns:
        clean_col = col.strip().replace(' ', '')
        if clean_col in cleaned_mapping:
            final_map[col] = cleaned_mapping[clean_col]
    return final_map

def process_and_insert_data(conn, file_path, table_name, columns_mapping):
    try:
        df = pd.read_csv(file_path, encoding='GBK', on_bad_lines='skip', low_memory=False)
        print(f"\n开始处理文件: {file_path}")

        # 1) 清理原始列名
        df.columns = df.columns.str.strip().str.replace(' ', '', regex=False)
        df = df.loc[:, ~df.columns.str.contains('^Unnamed', regex=True)]

        # 2) 构建并应用重命名映射（更健壮）
        clean_map = create_clean_mapping(df.columns, columns_mapping)
        df.rename(columns=clean_map, inplace=True)

        # 3) 如果某些期望的列不存在，则补齐（避免后续列不匹配）
        expected_cols = list(columns_mapping.values())
        for col in expected_cols:
            if col not in df.columns:
                df[col] = None  # 补空值
        # 但保留读取到的其它列（比如文件可能有额外列）
        # 我们后面会用 df.columns 作为插入列顺序

        print("重命名后的列名:")
        print(df.columns.tolist())

        # 4) 类型转换（批量）
        float_cols = [
            'trade_price', 'trade_amount', 'iopv', 'total_amount_today',
            'high_price', 'low_price', 'open_price', 'prev_close',
            'ask_price_1', 'ask_price_2', 'ask_price_3', 'ask_price_4', 'ask_price_5',
            'ask_price_6', 'ask_price_7', 'ask_price_8', 'ask_price_9', 'ask_price_10',
            'bid_price_1', 'bid_price_2', 'bid_price_3', 'bid_price_4', 'bid_price_5',
            'bid_price_6', 'bid_price_7', 'bid_price_8', 'bid_price_9', 'bid_price_10',
            'avg_ask_price', 'avg_bid_price', 'unweighted_index', 'price'
        ]
        bigint_cols = [
            'trade_volume', 'trade_count', 'total_volume_today',
            'ask_volume_1', 'ask_volume_2', 'ask_volume_3', 'ask_volume_4', 'ask_volume_5',
            'ask_volume_6', 'ask_volume_7', 'ask_volume_8', 'ask_volume_9', 'ask_volume_10',
            'bid_volume_1', 'bid_volume_2', 'bid_volume_3', 'bid_volume_4', 'bid_volume_5',
            'bid_volume_6', 'bid_volume_7', 'bid_volume_8', 'bid_volume_9', 'bid_volume_10',
            'total_ask_volume', 'total_bid_volume', 'order_id', 'exchange_order_id', 'volume'
        ]
        integer_cols = ['total_stocks', 'stocks_up', 'stocks_down', 'stocks_flat']
        text_cols = ['symbol', 'exchange_code', 'trade_flag', 'bs_flag', 'order_type', 'order_code']

        # 对实际存在的列批量转换
        to_float = [c for c in float_cols if c in df.columns]
        to_int = [c for c in (bigint_cols + integer_cols) if c in df.columns]
        to_text = [c for c in text_cols if c in df.columns]

        if to_float:
            df[to_float] = df[to_float].apply(pd.to_numeric, errors='coerce').fillna(0.0).astype(float)
        if to_int:
            # 先转为 numeric 再填充 0，然后轉為 int（注意 NaN 已被填 0）
            df[to_int] = df[to_int].apply(pd.to_numeric, errors='coerce').fillna(0).astype(int)
        if to_text:
            df[to_text] = df[to_text].fillna('').astype(str)

        # 5) 处理日期+时间 -> event_time（带时区）
        if 'date' in df.columns and 'time' in df.columns:
            df['date'] = df['date'].astype(str)
            df['time'] = df['time'].astype(str)
            event_time = pd.to_datetime(
                df['date'] + ' ' + df['time'],
                format='%Y%m%d %H%M%S%f',
                errors='coerce'
            )
            # 对中国时区没有 DST 的情况下，直接 localize 即可
            event_time = event_time.dt.tz_localize('Asia/Shanghai')
            df['event_time'] = event_time
            # 丢掉无法解析的行
            df.dropna(subset=['event_time'], inplace=True)
            df.drop(columns=['date', 'time'], inplace=True)
        else:
            print("警告: 缺少 'date' 或 'time' 列，跳过 event_time 构造。")

        # 6) 构造插入数据
        df_to_insert = df.copy()
        db_cols_to_insert = df_to_insert.columns.tolist()
        tuples = [tuple(x) for x in df_to_insert.to_numpy()]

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

        if not tuples:
            print(f"没有数据可插入到 {table_name} 表，跳过。")
            return

        # 7) 安全构建 SQL（使用 psycopg2.sql），并用 execute_values 批量插入
        cols_identifiers = [sql.Identifier(c) for c in db_cols_to_insert]
        fields = sql.SQL(',').join(cols_identifiers)
        query = sql.SQL("INSERT INTO {table} ({fields}) VALUES %s ON CONFLICT DO NOTHING").format(
            table=sql.Identifier(table_name),
            fields=fields
        )
        with conn.cursor() as cursor:
            # execute_values 期望 SQL 中有一个 %s 用来替换多个值块
            execute_values(cursor, query.as_string(conn), tuples, page_size=1000)
        conn.commit()
        print(f"成功导入 {len(df_to_insert)} 条数据到 {table_name} 表。")

    except Exception as e:
        conn.rollback()
        print(f"处理文件 {file_path} 时出错: {e}")

def main():
    conn = connect_to_db()
    if not conn:
        return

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
                '加权平均叫卖价': 'avg_ask_price',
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
