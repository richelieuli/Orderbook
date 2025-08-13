import pandas as pd
import os

# --- 请将这个路径修改为你的LV2数据解压后的根目录 ---
# 这个目录应该包含日期文件夹 (例如 20250603, 20250604 等)
root_lv2_data_directory = r'E:\lv2_202506'
# --------------------------------------------------

print(f"--- 正在搜索并处理 '{root_lv2_data_directory}' 及其子目录下的所有 CSV 文件 ---")

found_csv_files = []
# 遍历目录及其所有子目录，查找CSV文件
for root, dirs, files in os.walk(root_lv2_data_directory):
    for filename in files:
        if filename.endswith('.csv'):
            found_csv_files.append(os.path.join(root, filename))

if not found_csv_files:
    print(f"在 '{root_lv2_data_directory}' 及其子目录下未找到任何 CSV 文件。请确认路径和文件结构。")
else:
    # 我们可以选择只处理前几个文件作为示例，以免输出过多
    # 如果你想处理所有文件，可以移除 [:5]
    files_to_process = found_csv_files[:5] # 限制只处理前5个文件作为示例
    if len(found_csv_files) > 5:
        print(f"找到 {len(found_csv_files)} 个CSV文件，将处理前 {len(files_to_process)} 个进行结构分析。\n")
    else:
        print(f"找到 {len(found_csv_files)} 个CSV文件，将处理所有文件进行结构分析。\n")

    for full_csv_path in files_to_process:
        print(f"--- 正在处理文件: {full_csv_path} ---")
        try:
            # 使用 GBK 编码读取CSV文件
            df = pd.read_csv(full_csv_path, encoding='GBK')

            print("数据预览 (前5行):")
            print(df.head())
            print("\n")

            print("列名和Pandas推断的数据类型:")
            df.info(verbose=True, show_counts=True)
            print("\n")

            print("描述性统计信息:")
            print(df.describe())
            print("\n" + "="*50 + "\n")

        except pd.errors.EmptyDataError:
            print(f"警告: 文件 '{full_csv_path}' 是空的。")
        except pd.errors.ParserError as pe:
            print(f"解析文件 '{full_csv_path}' 时出错: {pe}。可能是分隔符问题或其他格式问题。")
        except Exception as e:
            print(f"处理文件 '{full_csv_path}' 时发生未知错误: {e}")