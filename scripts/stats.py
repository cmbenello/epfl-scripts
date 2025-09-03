import numpy as np
# import numba
import math

# @numba.jit(parallel=True)
def get_stats(data):
    min = np.min(data)
    max = np.max(data)
    mean = np.mean(data)
    median = np.median(data)
    std = np.std(data)
    var = np.var(data)
    sum = np.sum(data)
    different_values = len(np.unique(data))
    # average delta between consecutive values
    # take the absolute value of the difference between consecutive values
    average_delta = np.mean(np.abs(np.diff(data)))
    # average run length (consecutive values which are the same) using only numpy
    average_run_length = np.mean(
        np.diff(np.where(np.concatenate(([True], data[1:] != data[:-1], [True])))[0]))

    return min, max, mean, median, std, var, sum, different_values, average_delta, average_run_length

def print_stats(data):
    min, max, mean, median, std, var, sum, different_values, average_delta, average_run_length = get_stats(
        data)
    num_values = len(data)
    # print first 10 values
    print("First 10 values: ", data[:10])

    # print last 10 values
    print("Last 10 values: ", data[-10:])

    print("Min: ", min)
    print("Max: ", max)
    print("Mean: ", mean)
    print("Median: ", median)
    print("Std: ", std)
    print("Var: ", var)
    # print("Sum: ", sum)
    print("Count: ", num_values)
    print("Different values: ", different_values)
    print("Average delta: ", average_delta)
    print("Average run length: ", average_run_length)

    # print percentage different values
    print("Percentage different values: ", different_values/num_values*100)


columns_names = ['customer.csv.c_custkey', 'part.csv.p_partkey',
                 'lineorder.csv.lo_custkey', 'lineorder.csv.lo_partkey']

# test_data = np.array([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 29, 29, 29, 29, 29, 29, 29, 29, 29, 29, 29])

test_data = np.array([1, 1, 1, 1, 1, 1, 1, 1, 20, 20, 20, 20, 20, 20, 21, 22])


# if __name__ == "__main__":
#     print(" --------> TEST DATA ")
#     print(test_data)
#     print_stats(test_data)

#     for column_name in columns_names:
#         # read the binary file (containing 32-bit (4-byte) signed integer (little-endian) from the file)
#         data = np.fromfile('/scratch-tmp/data/ssbm1000/' +
#                         column_name, dtype=np.int32)
#         print(" --------> " + column_name)
#         print_stats(data)
#         print("\n")




def compute_extended_price(level, ext_price):
    SCALE_FACTOR = 37500
    BITMASK_L1 = 0xFF
    BITMASK_L2 = 0xE0

    if level == 1:
        return (ext_price // SCALE_FACTOR) & BITMASK_L1
    elif level == 2:
        return (int(math.log2(ext_price // SCALE_FACTOR) * 20)) & BITMASK_L2
    else:
        return ext_price

def rpb_routine(p: int) -> int:
    price = 90000
    price += (p // 10) % 20001
    price += (p % 1000) * 100
    
    return price


if __name__ == "__main__":

    #output_dir = f'/nvme5/chasiali/data/ssbm1000_level{level}'

    #lo_partkey = np.fromfile('/nvme19/data/ssbm1000/lineorder.csv.lo_partkey', dtype=np.int32)
    #lo_quantity = np.fromfile('/nvme19/data/ssbm1000/lineorder.csv.lo_quantity', dtype=np.int32)

    ss_promo = np.fromfile('/nvme4/benello/data/uncompressed_tpcds3000_0_1/promotion.csv.p_promo_sk_0_1', dtype=np.int32)
    i_item  = np.fromfile('/nvme4/benello/data/uncompressed_tpcds3000_0_1/item.csv.i_item_sk_0_1', dtype=np.int32)
    ss_quantity_1 = np.fromfile('/nvme4/benello/data/uncompressed_tpcds3000_0_1/store_sales.csv.ss_quantity_0_1', dtype=np.int32)
    
    #print("promo stats, ")
    #print_stats(ss_promo)
    #print("item stats, ")
    #print_stats(i_item)
    print("quantity stats, ")
    print_stats(ss_quantity_1)
