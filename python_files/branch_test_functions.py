def choose_branch():
    value = 5   # your logic
    print("Branch decision function started")
    print(f"Value = {value}")

    if value > 10:
        print("Branch chosen: task_branch_high")
        return "task_branch_high"
    else:
        print("Branch chosen: task_branch_low")
        return "task_branch_low"

def run_high_branch():
    print("### HIGH branch executed ###")

def run_low_branch():
    print("### LOW branch executed ###")