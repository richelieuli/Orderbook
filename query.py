import psycopg2

def count_table_rows(host, dbname, user, password):
    """
    连接到 PostgreSQL 数据库，并查询指定表的行数。
    
    Args:
        host (str): 数据库主机名。
        dbname (str): 数据库名。
        user (str): 用户名。
        password (str): 密码。
    """
    conn = None
    try:
        # 建立数据库连接
        conn = psycopg2.connect(
            host=host,
            dbname=dbname,
            user=user,
            password=password
        )
        print("成功连接到数据库！")

        # 要查询的表名列表
        tables = ['trades', 'order_flow', 'market_snapshots']
        
        with conn.cursor() as cursor:
            for table_name in tables:
                # 构造SQL查询语句
                query = f"SELECT COUNT(*) FROM {table_name};"
                
                # 执行查询
                cursor.execute(query)
                
                # 获取查询结果，cursor.fetchone() 返回一个元组，例如 (12345,)
                row_count = cursor.fetchone()[0]
                
                print(f"表 '{table_name}' 的数据条数为: {row_count}")

    except Exception as e:
        print(f"查询数据库时出错: {e}")
    finally:
        if conn:
            conn.close()
            print("数据库连接已关闭。")

# 替换成你的数据库连接信息
DB_NAME = 'stock_lv2_db'
DB_USER = 'postgres'
DB_PASSWORD = 'Gongzhulu2001'  # 替换为你的PostgreSQL密码（建议改为从 .env 读取）
DB_HOST = 'localhost'
DB_PORT = '5432'

# 调用函数
if __name__ == '__main__':
    count_table_rows(DB_HOST, DB_NAME, DB_USER, DB_PASSWORD)